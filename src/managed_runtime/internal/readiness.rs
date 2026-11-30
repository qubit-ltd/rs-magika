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
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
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
