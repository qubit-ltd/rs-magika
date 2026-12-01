// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Worker resources retained between startup and runtime construction.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc::SyncSender;
use std::thread::JoinHandle;

use super::AdmissionGate;
use super::Job;
use super::TaskState;

/// Owns a worker during startup until runtime construction succeeds.
///
/// Dropping this value disconnects the job queue without waiting for native
/// session initialization to finish.
pub(super) struct StartingWorker {
    /// Queue sender that keeps the worker alive after it initializes.
    pub(super) sender: SyncSender<Job>,
    /// Handle for the session-owning thread.
    pub(super) handle: JoinHandle<()>,
    /// Admission state shared with the worker.
    pub(super) admission_gate: Arc<Mutex<AdmissionGate>>,
    /// Tasks whose resources have not yet been released.
    pub(super) tasks: Arc<Mutex<Vec<Arc<TaskState>>>>,
}
