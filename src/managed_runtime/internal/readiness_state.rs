// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Result and waker state shared during worker startup.

use std::task::Waker;

use qubit_mime::MimeResult;

/// Startup state accessed under one lock to avoid lost asynchronous wakeups.
#[derive(Default)]
pub(super) struct ReadinessState {
    /// Result set once by the worker and taken once by its constructor.
    pub(super) result: Option<MimeResult<()>>,
    /// Constructor to wake after the result is available.
    pub(super) waker: Option<Waker>,
}
