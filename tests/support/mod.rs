// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

mod async_test_driver;
#[cfg(feature = "bundled-onnxruntime")]
mod detector;
#[cfg(feature = "bundled-onnxruntime")]
mod failing_read_seek;
#[cfg(feature = "bundled-onnxruntime")]
mod operation_helpers;
#[cfg(feature = "bundled-onnxruntime")]
mod provider_file_system_spi;
#[cfg(feature = "bundled-onnxruntime")]
mod real_file_case;
#[cfg(feature = "bundled-onnxruntime")]
mod sparse_read_seek;
#[cfg(feature = "bundled-onnxruntime")]
mod static_media_stream_classifier;

pub(crate) use async_test_driver::join_before;
pub(crate) use async_test_driver::run_ready;
pub(crate) use async_test_driver::run_until;
pub(crate) use async_test_driver::wait_for_stage;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use detector::detector;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use failing_read_seek::FailingReadSeek;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use operation_helpers::ShutdownBlocking;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use provider_file_system_spi::AsyncProviderGate;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use provider_file_system_spi::AsyncProviderGatePoint;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use provider_file_system_spi::ProviderFileSystemSpi;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use provider_file_system_spi::ProviderObservations;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use provider_file_system_spi::ProviderReadCompletionGate;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use real_file_case::RealFileCase;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use sparse_read_seek::SparseReadSeek;
#[cfg(feature = "bundled-onnxruntime")]
pub(crate) use static_media_stream_classifier::StaticMediaStreamClassifier;
