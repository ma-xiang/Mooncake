# CMake generated Testfile for 
# Source directory: /workspace/mooncake-store/tests/e2e
# Build directory: /workspace/build-store/mooncake-store/tests/e2e
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test(storage_backend_e2e_test "/workspace/build-store/mooncake-store/tests/e2e/storage_backend_e2e_test")
set_tests_properties(storage_backend_e2e_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-store/tests/e2e/CMakeLists.txt;93;add_test;/workspace/mooncake-store/tests/e2e/CMakeLists.txt;0;")
add_test(gc_e2e_test "/workspace/build-store/mooncake-store/tests/e2e/gc_e2e_test")
set_tests_properties(gc_e2e_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-store/tests/e2e/CMakeLists.txt;108;add_test;/workspace/mooncake-store/tests/e2e/CMakeLists.txt;0;")
add_test(oplog_batch_e2e_test "/workspace/build-store/mooncake-store/tests/e2e/oplog_batch_e2e_test")
set_tests_properties(oplog_batch_e2e_test PROPERTIES  LABELS "oplog_batch_smoke" _BACKTRACE_TRIPLES "/workspace/mooncake-store/tests/e2e/CMakeLists.txt;112;add_test;/workspace/mooncake-store/tests/e2e/CMakeLists.txt;0;")
