# Distributed under the OSI-approved BSD 3-Clause License.  See accompanying
# file Copyright.txt or https://cmake.org/licensing for details.

cmake_minimum_required(VERSION 3.5)

file(MAKE_DIRECTORY
  "/workspace/build-store/mooncake-store/src/spdiag-src"
  "/workspace/build-store/mooncake-store/src/spdiag-build"
  "/workspace/build-store/mooncake-store/src/spdiag-subbuild/spdiag-populate-prefix"
  "/workspace/build-store/mooncake-store/src/spdiag-subbuild/spdiag-populate-prefix/tmp"
  "/workspace/build-store/mooncake-store/src/spdiag-subbuild/spdiag-populate-prefix/src/spdiag-populate-stamp"
  "/workspace/build-store/mooncake-store/src/spdiag-subbuild/spdiag-populate-prefix/src"
  "/workspace/build-store/mooncake-store/src/spdiag-subbuild/spdiag-populate-prefix/src/spdiag-populate-stamp"
)

set(configSubDirs )
foreach(subDir IN LISTS configSubDirs)
    file(MAKE_DIRECTORY "/workspace/build-store/mooncake-store/src/spdiag-subbuild/spdiag-populate-prefix/src/spdiag-populate-stamp/${subDir}")
endforeach()
if(cfgdir)
  file(MAKE_DIRECTORY "/workspace/build-store/mooncake-store/src/spdiag-subbuild/spdiag-populate-prefix/src/spdiag-populate-stamp${cfgdir}") # cfgdir has leading slash
endif()
