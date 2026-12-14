// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Synchronous sampling requests served by an async range reader.

mod async_sample_driver;
mod bridge_state;
mod internal;
mod read_request;
mod response;

use std::future::poll_fn;
use std::io;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::task::Poll;
#[cfg(test)]
use qubit_atomic::atomic::RmwOrder;
#[cfg(test)]
use qubit_atomic::Atomic;

pub(crate) use async_sample_driver::AsyncSampleDriver;
pub(crate) use read_request::ReadRequest;

use self::bridge_state::BridgeState;
use self::internal::BridgeClosed;
use self::response::Response;
use self::response::set_response;
use super::waker_notify;

/// Coordinates one synchronous worker with one asynchronous range driver.
///
/// The worker may have at most one unanswered request. Closing the bridge wakes
/// a worker waiting on either the request slot or its response.
pub(crate) struct AsyncSampleBridge {
    /// Fixed source length used to validate every requested range.
    length: u64,
    /// Pending request and driver notification protected by a mutex.
    state: Mutex<BridgeState>,
    /// Wakes a worker waiting for the sole request slot.
    changed: Condvar,
    /// Test synchronization for proving a reader reached the request-slot wait.
    #[cfg(test)]
    waiting_readers: Atomic<usize>,
    /// Test synchronization for proving a worker reached the response wait.
    #[cfg(test)]
    waiting_responses: Atomic<usize>,
}

impl AsyncSampleBridge {
    #[cfg(test)]
    pub(crate) fn test_state_lock_available(&self) -> bool {
        self.state.try_lock().is_ok()
    }

    #[cfg(test)]
    pub(crate) fn test_driver_waker_matches(&self, candidate: &std::task::Waker) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .driver_waker
            .as_ref()
            .is_some_and(|waker| waker.will_wake(candidate))
    }

    /// Creates a bridge for a resource with the supplied length.
    ///
    /// # Parameters
    ///
    /// * `length` - Immutable resource length used for range validation.
    ///
    /// # Returns
    ///
    /// A shared bridge in the open state.
    pub(crate) fn new(length: u64) -> Arc<Self> {
        Arc::new(Self {
            length,
            state: Mutex::new(BridgeState::new()),
            changed: Condvar::new(),
            #[cfg(test)]
            waiting_readers: Atomic::new(0),
            #[cfg(test)]
            waiting_responses: Atomic::new(0),
        })
    }

    /// Returns the resource length fixed when the bridge was created.
    #[must_use]
    #[inline]
    pub(crate) const fn length(&self) -> u64 {
        self.length
    }

    /// Blocks the sampler until the async driver answers this range or closes.
    ///
    /// # Parameters
    ///
    /// * `offset` - Start offset within the fixed resource length.
    /// * `output` - Exact-size destination requested by the sampler.
    ///
    /// # Errors
    ///
    /// Returns `InvalidInput` for an overflowing range, `UnexpectedEof` for a
    /// range beyond the resource or a short provider response, and
    /// `Interrupted` when the bridge closes before the range is answered.
    pub(crate) fn read_at(self: &Arc<Self>, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let end = offset
            .checked_add(output.len() as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "sample range offset overflow"))?;
        if end > self.length {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "sample range exceeds resource length",
            ));
        }
        if output.is_empty() {
            return Ok(());
        }

        let response = Arc::new(Response::new());
        let request = ReadRequest::new(offset, output.len(), Arc::clone(&response), Arc::downgrade(self));
        let wake = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            while !state.closed && (state.pending.is_some() || state.active.is_some()) {
                #[cfg(test)]
                let _ = self.waiting_readers.rmw(RmwOrder::Release).fetch_add(1);
                state = self.changed.wait(state).unwrap_or_else(|error| error.into_inner());
                #[cfg(test)]
                let _ = self.waiting_readers.rmw(RmwOrder::Release).fetch_sub(1);
            }
            if state.closed {
                return Err(closed_error());
            }
            state.pending = Some(request);
            state.driver_waker.take()
        };
        if let Some(waker) = wake {
            waker_notify::wake(waker);
        }

        let mut result = response.result.lock().unwrap_or_else(|error| error.into_inner());
        while result.is_none() {
            #[cfg(test)]
            let _ = self.waiting_responses.rmw(RmwOrder::Release).fetch_add(1);
            result = response.ready.wait(result).unwrap_or_else(|error| error.into_inner());
            #[cfg(test)]
            let _ = self.waiting_responses.rmw(RmwOrder::Release).fetch_sub(1);
        }
        match result.take().expect("response checked") {
            Ok(bytes) if bytes.len() == output.len() => {
                output.copy_from_slice(&bytes);
                Ok(())
            }
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "async range returned a short read",
            )),
            Err(error) => Err(error),
        }
    }

    /// Waits asynchronously for the next worker range request.
    ///
    /// # Returns
    ///
    /// The next request, or `None` after bridge shutdown.
    pub(crate) async fn next_request(self: &Arc<Self>) -> Option<ReadRequest> {
        poll_fn(|cx| {
            let mut candidate = Some(cx.waker().clone());
            let (result, old) = {
                let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
                if let Some(request) = state.pending.take() {
                    state.active = Some(Arc::clone(&request.response));
                    (Poll::Ready(Some(request)), None)
                } else if state.closed {
                    (Poll::Ready(None), None)
                } else if state
                    .driver_waker
                    .as_ref()
                    .is_none_or(|waker| !candidate.as_ref().is_some_and(|candidate| waker.will_wake(candidate)))
                {
                    (
                        Poll::Pending,
                        candidate.take().and_then(|waker| state.driver_waker.replace(waker)),
                    )
                } else {
                    (Poll::Pending, None)
                }
            };
            drop(old);
            drop(candidate);
            result
        })
        .await
    }

    /// Waits until worker cancellation or completion closes the bridge.
    pub(crate) async fn closed(&self) {
        poll_fn(|cx| {
            let mut candidate = Some(cx.waker().clone());
            let result = {
                let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
                if state.closed {
                    Poll::Ready(())
                } else if !state
                    .close_wakers
                    .iter()
                    .any(|waker| candidate.as_ref().is_some_and(|candidate| waker.will_wake(candidate)))
                {
                    if let Some(waker) = candidate.take() {
                        state.close_wakers.push(waker);
                    }
                    Poll::Pending
                } else {
                    Poll::Pending
                }
            };
            drop(candidate);
            result
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn wait_for_test_waiters(&self, readers: usize, responses: usize, timeout: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if self.waiting_readers.load() >= readers
                && self.waiting_responses.load() >= responses
            {
                return true;
            }
            std::thread::yield_now();
        }
        false
    }

    /// Creates the async-side cancellation guard for this bridge.
    ///
    /// # Returns
    ///
    /// A guard that closes this bridge when dropped.
    pub(crate) fn driver(self: &Arc<Self>) -> AsyncSampleDriver {
        AsyncSampleDriver {
            bridge: Arc::clone(self),
        }
    }

    /// Closes the bridge and wakes both participants, including an active read.
    pub(crate) fn close(&self) {
        let (waker, close_wakers, pending, active) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.closed = true;
            (
                state.driver_waker.take(),
                std::mem::take(&mut state.close_wakers),
                state.pending.take(),
                state.active.take(),
            )
        };
        let error = || Err(closed_error());
        if let Some(request) = pending {
            set_response(&request.response, error());
            drop(request);
        }
        if let Some(response) = active {
            set_response(&response, error());
        }
        self.changed.notify_all();
        if let Some(waker) = waker {
            waker_notify::wake(waker);
        }
        waker_notify::wake_all(close_wakers);
    }
}

/// Creates the interruption returned when a worker's bridge has closed.
pub(crate) fn closed_error() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, BridgeClosed)
}

/// Returns whether an I/O error came from closing the internal sample bridge.
///
/// # Parameters
///
/// * `error` - I/O error returned by the sample bridge operation.
///
/// # Returns
///
/// `true` when the error carries the private bridge-close marker.
pub(crate) fn is_closed_error(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|source| source.is::<BridgeClosed>())
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Waker;

    use super::AsyncSampleBridge;

    #[test]
    fn test_poisoned_bridge_state_still_serves_a_read() {
        let bridge = AsyncSampleBridge::new(4);
        let poison_bridge = Arc::clone(&bridge);
        let _ = std::thread::spawn(move || {
            let _state = poison_bridge.state.lock().unwrap();
            panic!("poison bridge state for recovery test");
        })
        .join();

        let worker_bridge = Arc::clone(&bridge);
        let worker = std::thread::spawn(move || {
            let mut bytes = [0; 2];
            worker_bridge.read_at(1, &mut bytes).unwrap();
            bytes
        });
        let request = block_on(bridge.next_request()).expect("worker should publish a read request");
        assert_eq!((1, 2), (request.offset(), request.len()));
        assert!(
            bridge.wait_for_test_waiters(0, 1, std::time::Duration::from_secs(2)),
            "poison-recovery worker should await its response"
        );
        request.respond(Ok(vec![7, 9]));
        assert_eq!(
            [7, 9],
            crate::tests::internal::bridge_wait::join_before(
                worker,
                "poisoned bridge response",
                std::time::Duration::from_secs(2),
            )
        );
    }

    #[test]
    fn test_close_and_closed_recover_a_poisoned_bridge_state() {
        let bridge = AsyncSampleBridge::new(0);
        let poison_bridge = Arc::clone(&bridge);
        let _ = std::thread::spawn(move || {
            let _state = poison_bridge.state.lock().unwrap();
            panic!("poison bridge state before close");
        })
        .join();

        bridge.close();
        let waker = std::task::Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut closed = std::pin::pin!(bridge.closed());
        assert!(Future::poll(closed.as_mut(), &mut context).is_ready());
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if let Poll::Ready(output) = Future::poll(future.as_mut(), &mut context) {
                return output;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for poisoned bridge next_request"
            );
            std::thread::yield_now();
        }
    }
}
