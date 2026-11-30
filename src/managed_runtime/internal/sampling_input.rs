// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! AsyncInput adapter for a provider input borrowed during sampling.

use std::future::Future;

use magika::AsyncInput;
use magika::Result as MagikaResult;

use super::AsyncProviderInput;

/// Borrows a provider input for extraction while its guard retains ownership.
pub(super) struct SamplingInput<'a> {
    /// Provider input borrowed for the duration of asynchronous sampling.
    input: &'a mut AsyncProviderInput,
}

impl<'a> SamplingInput<'a> {
    /// Creates an adapter over an input owned by the provider driver guard.
    ///
    /// # Parameters
    ///
    /// * `input` - Provider input borrowed for extraction.
    pub(super) fn new(input: &'a mut AsyncProviderInput) -> Self {
        Self { input }
    }
}

impl AsyncInput for SamplingInput<'_> {
    /// Returns the provider input's length.
    fn length(&self) -> impl Future<Output = MagikaResult<u64>> {
        self.input.length()
    }

    /// Reads provider input bytes at the requested offset.
    ///
    /// # Parameters
    ///
    /// * `buffer` - Destination for the requested input bytes.
    /// * `offset` - Byte offset from which to read.
    fn read_at(&mut self, buffer: &mut [u8], offset: u64) -> impl Future<Output = MagikaResult<()>> {
        self.input.read_at(buffer, offset)
    }
}
