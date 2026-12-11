// =============================================================================
//    Copyright (c) 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================

use magika_dynamic_loader_fixture::verify_dynamic_loader_behavior;

#[test]
fn test_dynamic_loader_detects_content_and_stops_worker() {
    verify_dynamic_loader_behavior()
        .expect("dynamic loader should detect content and stop the inference worker");
}
