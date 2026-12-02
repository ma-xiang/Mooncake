# CMake generated Testfile for 
# Source directory: /workspace/mooncake-common/tests
# Build directory: /workspace/build-store/mooncake-common/tests
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test(default_config_test "/workspace/build-store/mooncake-common/tests/default_config_test")
set_tests_properties(default_config_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;7;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(environ_test "/workspace/build-store/mooncake-common/tests/environ_test")
set_tests_properties(environ_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;11;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(crc_checksum_test "/workspace/build-store/mooncake-common/tests/crc_checksum_test")
set_tests_properties(crc_checksum_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;16;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(rpc_client_io_threads_test "/workspace/build-store/mooncake-common/tests/rpc_client_io_threads_test")
set_tests_properties(rpc_client_io_threads_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;21;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(rpc_client_io_context_test "/workspace/build-store/mooncake-common/tests/rpc_client_io_context_test")
set_tests_properties(rpc_client_io_context_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;26;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(rpc_drain_guard_test "/workspace/build-store/mooncake-common/tests/rpc_drain_guard_test")
set_tests_properties(rpc_drain_guard_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;31;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(ascii_string_test "/workspace/build-store/mooncake-common/tests/ascii_string_test")
set_tests_properties(ascii_string_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;38;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(bool_parser_test "/workspace/build-store/mooncake-common/tests/bool_parser_test")
set_tests_properties(bool_parser_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;38;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(environment_value_parser_test "/workspace/build-store/mooncake-common/tests/environment_value_parser_test")
set_tests_properties(environment_value_parser_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;38;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(integer_parser_test "/workspace/build-store/mooncake-common/tests/integer_parser_test")
set_tests_properties(integer_parser_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;38;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(ib_link_speed_test "/workspace/build-store/mooncake-common/tests/ib_link_speed_test")
set_tests_properties(ib_link_speed_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;44;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
add_test(logging_sampling_zero_test "/workspace/build-store/mooncake-common/tests/logging_sampling_zero_test")
set_tests_properties(logging_sampling_zero_test PROPERTIES  ENVIRONMENT "MC_HIFREQ_LOG_SAMPLE_RATE=0" _BACKTRACE_TRIPLES "/workspace/mooncake-common/tests/CMakeLists.txt;49;add_test;/workspace/mooncake-common/tests/CMakeLists.txt;0;")
