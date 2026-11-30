// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Worker-side publication of session initialization results.

use std::sync::Arc;

use qubit_mime::MimeError;
use qubit_mime::MimeResult;

use super::readiness::Readiness;

/// Publishes successful initialization or a terminal startup error.
pub(super) struct WorkerReadySignal {
    /// State retained until the result is published.
    shared: Option<Arc<Readiness>>,
}

impl WorkerReadySignal {
    /// Creates a publishing signal for a shared startup result.
    ///
    /// # Parameters
    ///
    /// * `shared` - Startup result shared with the constructor.
    pub(super) fn new(shared: Arc<Readiness>) -> Self {
        Self { shared: Some(shared) }
    }

    /// Publishes the model session's result and wakes the constructor.
    ///
    /// # Parameters
    ///
    /// * `result` - Success or the original initialization error.
    pub(super) fn finish(mut self, result: MimeResult<()>) {
        if let Some(shared) = self.shared.take() {
            shared.publish(result);
        }
    }
}

impl Drop for WorkerReadySignal {
    /// Reports a worker exit that did not publish an initialization result.
    fn drop(&mut self) {
        if let Some(shared) = self.shared.take() {
            shared.publish(Err(MimeError::detector_backend(
                "magika",
                "worker exited during initialization",
            )));
        }
    }
}
