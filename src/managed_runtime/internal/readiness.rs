// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Shared synchronous and asynchronous worker startup notification.

use std::future::poll_fn;
use std::sync::Condvar;
use std::sync::Mutex;
use std::task::Poll;

use qubit_mime::MimeResult;

use super::readiness_state::ReadinessState;
use crate::internal::waker_notify;

/// Result and notifications shared by both sides of worker startup.
#[derive(Default)]
pub(super) struct Readiness {
    /// Result and constructor waker protected by one mutex.
    state: Mutex<ReadinessState>,
    /// Wakes the synchronous constructor after publication.
    ready: Condvar,
}

impl Readiness {
    /// Waits for startup completion on a synchronous call.
    ///
    /// # Errors
    ///
    /// Returns the initialization error or a backend error if the worker exits
    /// before sending a result.
    pub(super) fn wait_blocking(&self) -> MimeResult<()> {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        self.wait_blocking_with_state(state)
    }

    /// Waits for a published result while retaining an acquired state guard.
    ///
    /// # Parameters
    ///
    /// * `state` - Guard for the shared readiness state.
    ///
    /// # Errors
    ///
    /// Returns the initialization error or a backend error if the worker exits
    /// before sending a result.
    fn wait_blocking_with_state(&self, mut state: std::sync::MutexGuard<'_, ReadinessState>) -> MimeResult<()> {
        loop {
            if let Some(result) = state.result.take() {
                return result;
            }
            state = self.ready.wait(state).unwrap_or_else(|error| error.into_inner());
        }
    }

    /// Waits for startup completion without blocking the polling executor.
    ///
    /// # Errors
    ///
    /// Returns the initialization error or a backend error if the worker exits
    /// before sending a result.
    pub(super) async fn wait_async(&self) -> MimeResult<()> {
        poll_fn(|context| {
            let candidate = context.waker().clone();
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(result) = state.result.take() {
                return Poll::Ready(result);
            }
            let previous = state.waker.replace(candidate);
            drop(state);
            drop(previous);
            Poll::Pending
        })
        .await
    }

    /// Removes a registered constructor waker after startup cancellation.
    pub(super) fn clear_waker(&self) {
        let waker = self
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .waker
            .take();
        drop(waker);
    }

    /// Stores the terminal result before notifying the constructor.
    ///
    /// # Parameters
    ///
    /// * `result` - Worker startup result to publish.
    pub(super) fn publish(&self, result: MimeResult<()>) {
        let waker = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.result = Some(result);
            state.waker.take()
        };
        self.ready.notify_one();
        if let Some(waker) = waker {
            waker_notify::wake(waker);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Wake;
    use std::task::Waker;

    use qubit_mime::MimeResult;

    use super::Readiness;

    #[derive(Default)]
    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn poison_state(readiness: &Readiness, result: Option<MimeResult<()>>) {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut state = readiness.state.lock().expect("state should not be poisoned yet");
            state.result = result;
            panic!("poison readiness state for recovery test");
        }));
        assert!(outcome.is_err(), "the test must poison the readiness mutex");
    }

    #[test]
    fn test_async_wait_is_woken_by_published_result() {
        let readiness = Readiness::default();
        let wake_count = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&wake_count));
        let mut context = Context::from_waker(&waker);
        let mut wait = pin!(readiness.wait_async());

        assert!(wait.as_mut().poll(&mut context).is_pending());
        readiness.publish(Ok(()));

        assert_eq!(wake_count.0.load(Ordering::Relaxed), 1);
        assert!(matches!(wait.as_mut().poll(&mut context), Poll::Ready(Ok(()))));
    }

    #[test]
    fn test_clear_waker_releases_registered_async_waiter() {
        let readiness = Readiness::default();
        let wake_count = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&wake_count));
        let mut context = Context::from_waker(&waker);
        let mut wait = pin!(readiness.wait_async());

        assert!(wait.as_mut().poll(&mut context).is_pending());
        let retained_by_readiness = Arc::strong_count(&wake_count);
        readiness.clear_waker();

        assert_eq!(Arc::strong_count(&wake_count), retained_by_readiness - 1);
        readiness.publish(Ok(()));
        assert_eq!(wake_count.0.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_blocking_wait_returns_result_published_by_worker() {
        let readiness = Arc::new(Readiness::default());
        let (started_sender, started_receiver) = std::sync::mpsc::channel();
        let waiter_readiness = Arc::clone(&readiness);
        let waiter = std::thread::spawn(move || {
            let state = waiter_readiness.state.lock().expect("state should be available");
            started_sender.send(()).expect("test receiver should remain open");
            waiter_readiness.wait_blocking_with_state(state)
        });

        started_receiver.recv().expect("waiter thread should start");
        readiness.publish(Ok(()));

        assert!(waiter.join().expect("waiter thread should not panic").is_ok());
    }

    #[test]
    fn test_async_wait_recovers_poisoned_state_and_published_result() {
        let readiness = Readiness::default();
        poison_state(&readiness, None);
        let wake_count = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&wake_count));
        let mut context = Context::from_waker(&waker);
        let mut wait = pin!(readiness.wait_async());

        assert!(wait.as_mut().poll(&mut context).is_pending());
        readiness.publish(Ok(()));

        assert_eq!(wake_count.0.load(Ordering::Relaxed), 1);
        assert!(matches!(wait.as_mut().poll(&mut context), Poll::Ready(Ok(()))));
    }

    #[test]
    fn test_clear_waker_recovers_poisoned_state_and_releases_waiter() {
        let readiness = Readiness::default();
        let wake_count = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&wake_count));
        let mut context = Context::from_waker(&waker);
        let mut wait = pin!(readiness.wait_async());

        assert!(wait.as_mut().poll(&mut context).is_pending());
        poison_state(&readiness, None);
        let retained_by_readiness = Arc::strong_count(&wake_count);
        readiness.clear_waker();

        assert_eq!(Arc::strong_count(&wake_count), retained_by_readiness - 1);
        readiness.publish(Ok(()));
        assert_eq!(wake_count.0.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_blocking_wait_recovers_poisoned_state_result() {
        let readiness = Readiness::default();
        poison_state(&readiness, Some(Ok(())));

        assert!(readiness.wait_blocking().is_ok());
    }

    #[test]
    fn test_blocking_wait_recovers_poisoned_condvar_state_after_publication() {
        let readiness = Arc::new(Readiness::default());
        poison_state(&readiness, None);
        let (waiting_sender, waiting_receiver) = std::sync::mpsc::channel();
        let waiter_readiness = Arc::clone(&readiness);
        let waiter = std::thread::spawn(move || {
            let state = waiter_readiness.state.lock().unwrap_or_else(|error| error.into_inner());
            waiting_sender.send(()).expect("test receiver should remain open");
            waiter_readiness.wait_blocking_with_state(state)
        });

        waiting_receiver
            .recv()
            .expect("waiter should hold the state lock before waiting");
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _state = readiness.state.lock().unwrap_or_else(|error| error.into_inner());
            panic!("poison readiness state while waiter is in condvar wait");
        }));
        assert!(outcome.is_err(), "the notifier must poison the state lock");
        readiness.publish(Ok(()));

        assert!(waiter.join().expect("waiter thread should not panic").is_ok());
    }
}
