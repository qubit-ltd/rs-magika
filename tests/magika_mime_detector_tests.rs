// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
#![cfg(feature = "bundled-onnxruntime")]

use std::fs::File;
use std::future::Future;
use std::io::Cursor;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use qubit_config::Config;
use qubit_magika::MagikaMimeDetector;
use qubit_magika::MagikaMimeDetectorBuilder;
use qubit_magika::ManagedInferenceRuntime;
use qubit_mime::CONFIG_MIME_AMBIGUOUS_MIME_MAPPING;
use qubit_mime::CONFIG_MIME_DETECTOR_DEFAULT;
use qubit_mime::CONFIG_MIME_ENABLE_PRECISE_DETECTION;
use qubit_mime::CONFIG_MIME_PRECISE_DETECTION_PATTERNS;
use qubit_mime::ContentRequirement;
use qubit_mime::MediaStreamType;
use qubit_mime::MimeConfig;
use qubit_mime::MimeContentBackend;
use qubit_mime::MimeDetectionPolicy;
use qubit_mime::MimeDetector;
use qubit_mime::MimeDetectorAdapter;
use qubit_mime::MimeDetectorBackend;
use qubit_mime::MimeError;
use qubit_operation::GroupOptions;
use qubit_operation::ManagerOptions;
use qubit_operation::OperationManager;
use qubit_operation::OperationOptions;
use qubit_operation::OperationOutcome;
use qubit_operation::ShutdownMode;
use tempfile::NamedTempFile;

use crate::support::FailingReadSeek;
use crate::support::RealFileCase;
use crate::support::SparseReadSeek;
use crate::support::StaticMediaStreamClassifier;
use crate::support::detector;

/// Real fixture files used to exercise filesystem-backed Magika detection.
const REAL_FILE_CASES: &[RealFileCase] = &[
    RealFileCase {
        relative_path: "tests/fixtures/real_files/script.py",
        expected_mime: "text/x-python",
    },
    RealFileCase {
        relative_path: "tests/fixtures/real_files/script.sh",
        expected_mime: "text/x-shellscript",
    },
    RealFileCase {
        relative_path: "tests/fixtures/real_files/page.html",
        expected_mime: "text/html",
    },
    RealFileCase {
        relative_path: "tests/fixtures/real_files/data.json",
        expected_mime: "application/json",
    },
];

/// The content-backend API requests complete input and preserves reader
/// position.
#[test]
fn test_magika_content_backend_detects_complete_input() {
    let detector = detector();
    let backend: &dyn MimeContentBackend = detector;
    assert_eq!(backend.content_requirement(), ContentRequirement::Complete);
    assert_eq!(
        MimeDetectorBackend::max_test_bytes(detector),
        detector.max_buffer_size()
    );
    let content = include_bytes!("fixtures/real_files/script.py");
    let candidates = backend.detect_bytes(content).expect("content backend inference");
    assert_eq!(candidates, vec!["text/x-python"]);
    let async_candidates = block_on(MimeDetectorBackend::guess_from_content_async(detector, content))
        .expect("async content hook inference");
    assert_eq!(async_candidates, candidates);
    let empty = MimeDetectorBackend::guess_from_content(detector, b"").expect("empty content inference");
    let async_empty =
        block_on(MimeDetectorBackend::guess_from_content_async(detector, b"")).expect("async empty content inference");
    assert_eq!(async_empty, empty);
    let mut bytes = b"skip".to_vec();
    bytes.extend_from_slice(content);
    let mut reader = Cursor::new(bytes);
    reader.set_position(4);
    assert_eq!(
        backend.detect_reader(&mut reader).expect("complete reader inference"),
        candidates
    );
    assert_eq!(reader.position(), 4);
}

/// The async builder waits for a ready worker before returning a detector.
#[test]
fn test_async_builder_initializes_worker_before_detection() {
    let detector =
        block_on(MagikaMimeDetectorBuilder::default().build_async()).expect("async builder should initialize Magika");
    let candidates =
        MimeDetectorBackend::guess_from_content(&detector, include_bytes!("fixtures/real_files/script.py"))
            .expect("detector returned by async builder should classify content");
    assert_eq!(candidates, vec!["text/x-python"]);
}

/// Scoped runtime detection classifies owned bytes and releases the child.
#[test]
fn test_managed_runtime_detect_bytes_returns_result_and_settles() {
    let manager = OperationManager::new(ManagerOptions::default()).expect("manager should initialize");
    let runtime =
        Arc::new(ManagedInferenceRuntime::new(manager.clone(), 1024 * 1024).expect("runtime should initialize"));
    let service = manager
        .group(GroupOptions { capacity: 2 })
        .expect("service group should initialize");
    let request_runtime = Arc::clone(&runtime);
    let mut request_options = OperationOptions::default();
    request_options.limits.child_operations = 2;
    let mut request = service
        .as_async()
        .try_submit(request_options, move |scope| async move {
            request_runtime
                .detect_bytes(&scope, include_bytes!("fixtures/real_files/script.py").to_vec())
                .await
        })
        .expect("managed detection operation should be admitted");
    let outcome = block_on(request.wait_outcome()).expect("managed detection outcome should be available");
    let mime = match outcome {
        OperationOutcome::Succeeded(mime) => mime,
        OperationOutcome::Failed(error) => panic!("managed detection failed: {error:?}"),
        other => panic!("managed detection did not finish: {other:?}"),
    };
    assert_eq!(mime.as_deref(), Some("text/x-python"));
    assert!(block_on(request.wait_settlement()).all_released());
    assert!(
        runtime
            .shutdown_blocking(ShutdownMode::Drain, std::time::Duration::from_secs(2))
            .worker_stopped
    );
}

fn block_on<F: Future>(future: F) -> F::Output {
    struct ThreadWake(std::thread::Thread);
    impl Wake for ThreadWake {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        let now = std::time::Instant::now();
        assert!(now < deadline, "async content hook did not complete");
        std::thread::park_timeout(deadline.saturating_duration_since(now));
    }
}

#[test]
fn test_magika_content_backend_adapter_uses_remaining_reader_window() {
    let detector = detector();
    let backend: &dyn MimeContentBackend = detector;
    let adapter =
        MimeDetectorAdapter::new(MagikaMimeDetector::new().expect("bundled ONNX Runtime should initialize Magika"));
    let fixture = include_bytes!("fixtures/real_files/script.py");
    let mut bytes = b"skip".to_vec();
    bytes.extend_from_slice(fixture);

    let mut native_reader = Cursor::new(bytes.clone());
    native_reader.set_position(4);
    let native = backend
        .detect_reader(&mut native_reader)
        .expect("native content backend should detect the remaining window");
    assert_eq!(4, native_reader.position());

    let mut adapter_reader = Cursor::new(bytes);
    adapter_reader.set_position(4);
    let adapted = adapter
        .detect_reader(&mut adapter_reader)
        .expect("adapter should detect the remaining window");
    assert_eq!(native, adapted);
    assert_eq!(4, adapter_reader.position());

    let sparse_prefix = [b"skip".as_slice(), fixture].concat();
    let mut native_sparse = SparseReadSeek::new(1024 * 1024, sparse_prefix.clone());
    native_sparse
        .seek(SeekFrom::Start(4))
        .expect("sparse reader should seek");
    let native_sparse_result = backend
        .detect_reader(&mut native_sparse)
        .expect("native backend should detect sparse content");
    assert_eq!(native_sparse_result, native);
    assert_eq!(4, native_sparse.stream_position().expect("position should be readable"));

    let mut adapter_sparse = SparseReadSeek::new(1024 * 1024, sparse_prefix);
    adapter_sparse
        .seek(SeekFrom::Start(4))
        .expect("sparse reader should seek");
    let adapted_sparse = adapter
        .detect_reader(&mut adapter_sparse)
        .expect("adapter hook should detect sparse content");
    assert_eq!(native_sparse_result, adapted_sparse);
    assert!(
        adapter_sparse.bytes_read() <= 8 * 1024,
        "adapter should delegate to the sampling reader hook"
    );
    assert_eq!(
        4,
        adapter_sparse.stream_position().expect("position should be readable")
    );
}

#[test]
fn test_reader_window_content_backend_uses_sparse_reads() {
    let detector = detector();
    let backend: &dyn MimeContentBackend = detector;
    let fixture = include_bytes!("fixtures/real_files/script.py").to_vec();
    let mut reader = SparseReadSeek::new(32 * 1024 * 1024, fixture);
    reader.seek(SeekFrom::Start(0)).expect("sparse reader should seek");

    let candidates = backend
        .detect_reader(&mut reader)
        .expect("window detection should succeed");

    assert_eq!(vec!["text/x-python".to_owned()], candidates);
    assert!(reader.bytes_read() <= 8 * 1024);
    assert_eq!(0, reader.stream_position().expect("position should be readable"));
}

#[test]
fn test_reader_window_content_backend_starts_at_cursor() {
    let detector = detector();
    let backend: &dyn MimeContentBackend = detector;
    let fixture = include_bytes!("fixtures/real_files/script.py");
    let mut bytes = b"skip".to_vec();
    bytes.extend_from_slice(fixture);
    let expected = backend.detect_bytes(fixture).expect("fixture detection should succeed");
    let mut reader = Cursor::new(bytes);
    reader.seek(SeekFrom::Start(4)).expect("reader should seek");

    assert_eq!(
        expected,
        backend
            .detect_reader(&mut reader)
            .expect("window detection should succeed")
    );
    assert_eq!(4, reader.stream_position().expect("position should be readable"));
}

#[test]
fn test_reader_window_content_backend_restores_after_failure() {
    let mut reader = FailingReadSeek::new(b"script".to_vec(), true, None);
    let error =
        MimeContentBackend::detect_reader(detector(), &mut reader).expect_err("forced reader failure should propagate");
    assert!(matches!(error, MimeError::Io { .. }));
    assert_eq!(0, reader.position());
}

#[test]
fn test_remaining_reader_rejects_start_past_end_and_restores_position() {
    let detector = detector();
    let mut reader = Cursor::new(b"script".to_vec());
    reader.set_position(100);

    let error = MimeContentBackend::detect_reader(detector, &mut reader)
        .expect_err("remaining window must reject a start beyond the reader end");

    assert!(matches!(error, MimeError::Io(_)));
    assert_eq!(
        100,
        reader.position(),
        "failed detection must restore the original position"
    );
}

/// The complete-content contract survives an `Arc<dyn MimeDetector>` wrapper.
#[test]
fn test_magika_complete_content_contract_survives_shared_detector_wrapper() {
    let detector: Arc<dyn MimeDetector> =
        Arc::new(MagikaMimeDetector::new().expect("bundled ONNX Runtime should initialize Magika"));
    assert_eq!(detector.content_requirement(), ContentRequirement::Complete,);
    assert!(matches!(
        detector.detect_prefix(b"prefix", None, MimeDetectionPolicy::VerifyContent),
        Err(MimeError::CompleteContentRequired),
    ));
}

/// Verifies filename-only detection delegates to the MIME repository.
#[test]
fn test_magika_detector_delegates_filename_detection_to_repository() {
    let detector = detector();

    assert_eq!(
        Some("application/pdf".to_owned()),
        detector
            .detect_by_filename("document.pdf")
            .expect("filename detection should succeed")
    );
}

#[test]
fn test_unknown_content_uses_policy() {
    let detector = detector();
    let unknown = [0xff_u8];

    assert_eq!(
        None,
        detector
            .detect_by_content(&unknown)
            .expect("unknown content should be unmapped")
    );
    assert_eq!(
        Some("application/pdf".to_owned()),
        detector
            .detect(&unknown, Some("document.pdf"), MimeDetectionPolicy::Freedesktop)
            .expect("freedesktop policy should use filename fallback"),
    );
    assert_eq!(
        Some("application/pdf".to_owned()),
        detector
            .detect(&unknown, Some("document.pdf"), MimeDetectionPolicy::ContentFirst)
            .expect("content-first policy should use filename fallback when content is absent"),
    );
    assert_eq!(
        None,
        detector
            .detect(&unknown, Some("document.pdf"), MimeDetectionPolicy::VerifyContent)
            .expect("verify policy should reject absent content candidates"),
    );
    assert_eq!(
        Some("application/pdf".to_owned()),
        detector
            .detect(&unknown, Some("document.pdf"), MimeDetectionPolicy::PreferFilename)
            .expect("prefer-filename policy should skip content"),
    );
}

/// Verifies accessors expose the configured core and repository.
#[test]
fn test_magika_detector_builder_applies_mime_configuration() {
    let detector = MagikaMimeDetector::builder()
        .mime_config(MimeConfig::default())
        .build()
        .expect("bundled ONNX Runtime should initialize Magika");

    assert_eq!(
        Some("application/pdf".to_owned()),
        detector
            .detect_by_filename("document.pdf")
            .expect("configured detector should resolve repository filenames")
    );
}

/// Verifies the public builder accepts an application-owned operation manager.
#[test]
fn test_magika_detector_builder_uses_application_operation_manager() {
    let manager = OperationManager::new(ManagerOptions::default()).unwrap();
    let builder = MagikaMimeDetector::builder()
        .media_stream_classifier(None)
        .operation_manager(manager);
    assert!(format!("{builder:?}").contains("MagikaMimeDetectorBuilder"));
    let detector = builder.build().expect("configured detector should initialize");

    assert!(
        detector
            .shutdown_blocking(ShutdownMode::Drain, std::time::Duration::from_secs(1))
            .worker_stopped
    );
}

/// Verifies filename-preferred detection skips conflicting content inference.
#[test]
fn test_magika_detector_detect_prefers_filename_without_content_detection() {
    let detector = detector();

    assert_eq!(
        Some("application/pdf".to_owned()),
        detector
            .detect(b"not a pdf", Some("document.pdf"), MimeDetectionPolicy::PreferFilename,)
            .expect("combined detection should succeed")
    );
}

/// Verifies content verification can override a misleading filename.
#[test]
fn test_magika_detector_detect_verifies_content_when_policy_requires() {
    let detector = detector();

    assert_eq!(
        Some("text/x-python".to_owned()),
        detector
            .detect(
                b"#!/usr/bin/env python3\nprint('hello')\n",
                Some("script.txt"),
                MimeDetectionPolicy::VerifyContent,
            )
            .expect("combined detection should succeed")
    );
}

/// Verifies filename-preferred reader detection performs no content read.
#[test]
fn test_magika_detector_reader_detection_prefers_filename_without_reading() {
    let detector = detector();
    let mut reader = FailingReadSeek::new(b"not a pdf".to_vec(), true, None);

    let detected = MimeDetector::detect_reader(
        detector,
        &mut reader,
        Some("document.pdf"),
        MimeDetectionPolicy::PreferFilename,
    )
    .expect("filename-preferred reader detection should skip content reads");

    assert_eq!(Some("application/pdf".to_owned()), detected);
}

/// Verifies Magika I/O errors are converted to MIME I/O errors.
#[test]
fn test_magika_detector_reader_maps_magika_io_error() {
    let detector = detector();
    let mut reader = FailingReadSeek::new(b"not a pdf".to_vec(), true, None);

    let error = MimeDetector::detect_reader(detector, &mut reader, None, MimeDetectionPolicy::VerifyContent)
        .expect_err("Magika read failure should be reported");

    assert!(matches!(error, MimeError::Io(_)));
}

/// Verifies a panic during sampling does not poison the model session lock.
#[test]
fn test_magika_detector_sampling_panic_does_not_poison_session_lock() {
    let detector = MagikaMimeDetector::new().expect("bundled ONNX Runtime should initialize Magika");
    let mut reader = FailingReadSeek::new(b"not a pdf".to_vec(), false, None).panic_on_read();

    let panic_result = catch_unwind(AssertUnwindSafe(|| {
        let _ = MimeDetector::detect_reader(&detector, &mut reader, None, MimeDetectionPolicy::VerifyContent);
    }));
    assert!(panic_result.is_err());

    assert_eq!(
        Some("text/x-python".to_owned()),
        detector
            .detect_by_content(b"#!/usr/bin/env python3\nprint('ok')\n")
            .unwrap()
    );
}

/// Verifies successful reader detection restores the original position.
#[test]
fn test_magika_detector_restores_reader_position() {
    let detector = detector();
    let mut reader = Cursor::new(b"#!/bin/sh\necho hello\n".to_vec());
    reader.set_position(2);

    let detected = MimeDetector::detect_reader(
        detector,
        &mut reader,
        Some("script.sh"),
        MimeDetectionPolicy::VerifyContent,
    )
    .expect("reader detection should not fail");

    assert_eq!(Some("text/x-shellscript".to_owned()), detected);
    assert_eq!(2, reader.position());
}

/// Verifies a past-EOF reader error preserves its public error and cursor.
#[test]
fn test_magika_detector_reader_past_eof_returns_invalid_input_and_restores_position() {
    let detector = detector();
    let mut reader = Cursor::new(b"data".to_vec());
    reader.set_position(5);

    let error = MimeContentBackend::detect_reader(detector, &mut reader)
        .expect_err("a reader position past EOF cannot form a remaining window");

    assert!(matches!(
        error,
        MimeError::Io(ref io_error) if io_error.kind() == std::io::ErrorKind::InvalidInput
    ));
    assert_eq!(
        5,
        reader.position(),
        "the original reader position is restored on error"
    );
}

/// Verifies reader detection uses the configured stream classifier for
/// precise MIME refinement without consuming the reader position.
#[test]
fn test_magika_detector_reader_detection_refines_media_type() {
    let mut raw_config = Config::new();
    raw_config
        .set(CONFIG_MIME_DETECTOR_DEFAULT, "magika")
        .expect("detector default should be configurable");
    raw_config
        .set(CONFIG_MIME_ENABLE_PRECISE_DETECTION, true)
        .expect("precise detection should be configurable");
    raw_config
        .set(CONFIG_MIME_PRECISE_DETECTION_PATTERNS, "sh")
        .expect("precise patterns should be configurable");
    raw_config
        .set(
            CONFIG_MIME_AMBIGUOUS_MIME_MAPPING,
            "sh:Text/X-ShellScript,Audio/X-ShellScript",
        )
        .expect("ambiguous mapping should be configurable");
    let config = MimeConfig::from_config(&raw_config).expect("precise detector config should parse");
    let detector = MagikaMimeDetector::builder()
        .mime_config(config)
        .media_stream_classifier(Some(Arc::new(StaticMediaStreamClassifier::new(
            MediaStreamType::AudioOnly,
            Some(b'#'),
        ))))
        .build()
        .expect("bundled ONNX Runtime should initialize Magika");
    let mut reader = Cursor::new(b"#!/bin/sh\necho hello\n".to_vec());
    reader.set_position(2);

    let detected = MimeDetector::detect_reader(
        &detector,
        &mut reader,
        Some("script.sh"),
        MimeDetectionPolicy::VerifyContent,
    )
    .expect("reader detection should refine the MIME type");

    assert_eq!(Some("Audio/X-ShellScript".to_owned()), detected);
    assert_eq!(2, reader.position());
}

/// Verifies file detection reads content when verification is requested.
#[test]
fn test_magika_detector_detect_file_reads_content_when_policy_requires() {
    let detector = detector();
    let mut file = NamedTempFile::with_suffix(".txt").expect("temp file should be created");
    file.write_all(b"#!/usr/bin/env python3\nprint('hello')\n")
        .expect("temp file should be writable");

    let detected = detector
        .detect_file(file.path(), MimeDetectionPolicy::VerifyContent)
        .expect("file detection should succeed");

    assert_eq!(Some("text/x-python".to_owned()), detected);
}

/// Verifies filename-preferred file detection does not access a missing file.
#[test]
fn test_magika_detector_detect_file_prefers_filename_without_reading() {
    let detector = detector();

    let detected = detector
        .detect_file(Path::new("missing-document.pdf"), MimeDetectionPolicy::PreferFilename)
        .expect("filename-preferred file detection should skip content reads");

    assert_eq!(Some("application/pdf".to_owned()), detected);
}

/// Verifies missing files produce an I/O error when content is required.
#[test]
fn test_magika_detector_detect_file_reports_missing_file_io_error() {
    let detector = detector();

    let error = detector
        .detect_file(
            Path::new("missing-file-without-extension"),
            MimeDetectionPolicy::VerifyContent,
        )
        .expect_err("missing file should report an I/O error");

    assert!(matches!(error, MimeError::Io(_)));
}

/// Verifies filesystem detection recognizes the real fixture corpus.
#[test]
fn test_magika_detector_detect_file_recognizes_real_fixture_files() {
    let detector = detector();

    for case in REAL_FILE_CASES {
        let path = fixture_path(case.relative_path);
        let detected = detector
            .detect_file(&path, MimeDetectionPolicy::VerifyContent)
            .expect("real fixture file detection should succeed");

        assert_eq!(
            Some(case.expected_mime.to_owned()),
            detected,
            "fixture {} should be detected correctly",
            case.relative_path,
        );
    }
}

/// Verifies reader detection recognizes fixtures and restores every position.
#[test]
fn test_magika_reader_detects_real_fixtures_without_consuming_position() {
    let detector = detector();

    for case in REAL_FILE_CASES {
        let path = fixture_path(case.relative_path);
        let mut file = File::open(&path).expect("real fixture file should be readable");
        file.seek(SeekFrom::Start(1))
            .expect("real fixture file should be seekable");

        let filename = path.to_string_lossy();
        let detected =
            MimeDetector::detect_reader(detector, &mut file, Some(&filename), MimeDetectionPolicy::VerifyContent)
                .expect("real fixture reader detection should succeed");

        assert_eq!(
            Some(case.expected_mime.to_owned()),
            detected,
            "fixture {} should be detected correctly from a reader",
            case.relative_path,
        );
        assert_eq!(
            1,
            file.stream_position()
                .expect("real fixture reader position should be readable"),
            "fixture {} reader position should be restored",
            case.relative_path,
        );
    }
}

/// Verifies empty content remains classifiable after runtime shutdown.
#[test]
fn test_magika_detector_empty_content_survives_runtime_shutdown() {
    let detector = MagikaMimeDetector::new().expect("bundled ONNX Runtime should initialize Magika");
    let mime = Some("inode/x-empty".to_owned());

    assert_eq!(
        mime,
        detector.detect_by_content(b"").expect("empty content should classify")
    );
    assert!(
        detector
            .shutdown_blocking(ShutdownMode::Drain, std::time::Duration::from_secs(30))
            .worker_stopped
    );
    assert_eq!(
        mime,
        detector
            .detect_by_content(b"")
            .expect("ruled empty content remains available after runtime shutdown")
    );
}

/// Builds an absolute path to a crate fixture file.
///
/// # Parameters
///
/// * `relative_path` - Fixture path relative to the crate root.
///
/// # Returns
///
/// Absolute path to the requested fixture.
fn fixture_path(relative_path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative_path)
}
