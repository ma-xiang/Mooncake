# CMake generated Testfile for 
# Source directory: /workspace/mooncake-store/src
# Build directory: /workspace/build-store/mooncake-store/src
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test(store_gather_read_test "/workspace/build-store/mooncake-store/src/store_gather_read_test")
set_tests_properties(store_gather_read_test PROPERTIES  _BACKTRACE_TRIPLES "/workspace/mooncake-store/src/CMakeLists.txt;219;add_test;/workspace/mooncake-store/src/CMakeLists.txt;0;")
subdirs("cachelib_memory_allocator")
subdirs("local_ssd")
