// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Constructor-side wait for the worker's session initialization result.

use std::sync::Arc;

use qubit_mime::MimeResult;

use super::readiness::Readiness;
use super::worker_ready_signal::WorkerReadySignal;

/// Waits for the worker's one session initialization result.
pub(super) struct WorkerReadiness {
    /// State shared with the worker's signal.
    shared: Arc<Readiness>,
}

impl WorkerReadiness {
    /// Creates the two sides of a startup notification.
    ///
    /// # Returns
    ///
    /// The constructor's waiter and the worker's publishing signal.
    pub(super) fn pair() -> (Self, WorkerReadySignal) {
        let shared = Arc::new(Readiness::default());
        let signal = WorkerReadySignal::new(Arc::clone(&shared));
        (Self { shared }, signal)
    }

    /// Waits for the result on a synchronous call.
    ///
    /// # Errors
    ///
    /// Returns the initialization error or a backend error if the worker exits
    /// before sending a result.
    pub(super) fn wait_blocking(self) -> MimeResult<()> {
        self.shared.wait_blocking()
    }

    /// Waits for the result without blocking the polling executor.
    ///
    /// # Errors
    ///
    /// Returns the initialization error or a backend error if the worker exits
    /// before sending a result.
    pub(super) async fn wait_async(self) -> MimeResult<()> {
        self.shared.wait_async().await
    }
}

impl Drop for WorkerReadiness {
    /// Releases a registered constructor waker when startup is cancelled.
    fn drop(&mut self) {
        self.shared.clear_waker();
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

    use qubit_mime::MimeError;

    use super::WorkerReadiness;

    #[derive(Default)]
    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn test_readiness_preserves_result_published_before_first_poll() {
        let (ready, signal) = WorkerReadiness::pair();
        signal.finish(Ok(()));

        let mut wait = pin!(ready.wait_async());
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(wait.as_mut().poll(&mut context), Poll::Ready(Ok(()))));
    }

    #[test]
    fn test_worker_exit_reports_error_and_wakes_only_latest_waker() {
        let (ready, signal) = WorkerReadiness::pair();
        let mut wait = pin!(ready.wait_async());
        let original = Arc::new(WakeCount::default());
        let latest = Arc::new(WakeCount::default());
        let original_waker = Waker::from(Arc::clone(&original));
        let latest_waker = Waker::from(Arc::clone(&latest));
        let mut original_context = Context::from_waker(&original_waker);
        let mut latest_context = Context::from_waker(&latest_waker);
        assert!(wait.as_mut().poll(&mut original_context).is_pending());
        assert!(wait.as_mut().poll(&mut latest_context).is_pending());

        drop(signal);

        assert_eq!(original.0.load(Ordering::Relaxed), 0);
        assert_eq!(latest.0.load(Ordering::Relaxed), 1);
        assert!(matches!(
            wait.as_mut().poll(&mut latest_context),
            Poll::Ready(Err(MimeError::DetectorBackend { backend, reason }))
                if backend == "magika" && reason == "worker exited during initialization"
        ));
    }

    #[test]
    fn test_cancelled_constructor_releases_waker_before_worker_exits() {
        let (ready, signal) = WorkerReadiness::pair();
        let count = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&count));
        let mut context = Context::from_waker(&waker);
        {
            let mut wait = pin!(ready.wait_async());
            assert!(wait.as_mut().poll(&mut context).is_pending());
        }

        assert_eq!(Arc::strong_count(&count), 2);
        signal.finish(Ok(()));
        assert_eq!(count.0.load(Ordering::Relaxed), 0);
    }
}
