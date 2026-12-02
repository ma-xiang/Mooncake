# Install script for directory: /workspace/mooncake-integration

# Set the install prefix
if(NOT DEFINED CMAKE_INSTALL_PREFIX)
  set(CMAKE_INSTALL_PREFIX "/usr/local")
endif()
string(REGEX REPLACE "/$" "" CMAKE_INSTALL_PREFIX "${CMAKE_INSTALL_PREFIX}")

# Set the install configuration name.
if(NOT DEFINED CMAKE_INSTALL_CONFIG_NAME)
  if(BUILD_TYPE)
    string(REGEX REPLACE "^[^A-Za-z0-9_]+" ""
           CMAKE_INSTALL_CONFIG_NAME "${BUILD_TYPE}")
  else()
    set(CMAKE_INSTALL_CONFIG_NAME "Release")
  endif()
  message(STATUS "Install configuration: \"${CMAKE_INSTALL_CONFIG_NAME}\"")
endif()

# Set the component getting installed.
if(NOT CMAKE_INSTALL_COMPONENT)
  if(COMPONENT)
    message(STATUS "Install component: \"${COMPONENT}\"")
    set(CMAKE_INSTALL_COMPONENT "${COMPONENT}")
  else()
    set(CMAKE_INSTALL_COMPONENT)
  endif()
endif()

# Install shared libraries without execute permission?
if(NOT DEFINED CMAKE_INSTALL_SO_NO_EXE)
  set(CMAKE_INSTALL_SO_NO_EXE "1")
endif()

# Is this installation the result of a crosscompile?
if(NOT DEFINED CMAKE_CROSSCOMPILING)
  set(CMAKE_CROSSCOMPILING "FALSE")
endif()

# Set default install directory permissions.
if(NOT DEFINED CMAKE_OBJDUMP)
  set(CMAKE_OBJDUMP "/usr/bin/objdump")
endif()

if(CMAKE_INSTALL_COMPONENT STREQUAL "python" OR NOT CMAKE_INSTALL_COMPONENT)
  list(APPEND CMAKE_ABSOLUTE_DESTINATION_FILES
   "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/async_store.py")
  if(CMAKE_WARN_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(WARNING "ABSOLUTE path INSTALL DESTINATION : ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  if(CMAKE_ERROR_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(FATAL_ERROR "ABSOLUTE path INSTALL DESTINATION forbidden (by caller): ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  file(INSTALL DESTINATION "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake" TYPE FILE FILES "/workspace/mooncake-integration/../python/mooncake/async_store.py")
endif()

if(CMAKE_INSTALL_COMPONENT STREQUAL "python" OR NOT CMAKE_INSTALL_COMPONENT)
  list(APPEND CMAKE_ABSOLUTE_DESTINATION_FILES
   "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/conductor.py")
  if(CMAKE_WARN_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(WARNING "ABSOLUTE path INSTALL DESTINATION : ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  if(CMAKE_ERROR_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(FATAL_ERROR "ABSOLUTE path INSTALL DESTINATION forbidden (by caller): ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  file(INSTALL DESTINATION "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake" TYPE FILE FILES "/workspace/mooncake-integration/../python/mooncake/conductor.py")
endif()

if(CMAKE_INSTALL_COMPONENT STREQUAL "Unspecified" OR NOT CMAKE_INSTALL_COMPONENT)
  list(APPEND CMAKE_ABSOLUTE_DESTINATION_FILES
   "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/__init__.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/py.typed;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/buffer_pool.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/http_metadata_server.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/_launcher.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/cli_bench.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/transfer_engine_topology_dump.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/mooncake_connector_v1.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/vllm_v1_proxy_server.py")
  if(CMAKE_WARN_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(WARNING "ABSOLUTE path INSTALL DESTINATION : ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  if(CMAKE_ERROR_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(FATAL_ERROR "ABSOLUTE path INSTALL DESTINATION forbidden (by caller): ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  file(INSTALL DESTINATION "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake" TYPE FILE FILES
    "/workspace/mooncake-integration/../python/mooncake/__init__.py"
    "/workspace/mooncake-integration/../python/mooncake/py.typed"
    "/workspace/mooncake-integration/../python/mooncake/buffer_pool.py"
    "/workspace/mooncake-integration/../python/mooncake/http_metadata_server.py"
    "/workspace/mooncake-integration/../python/mooncake/_launcher.py"
    "/workspace/mooncake-integration/../python/mooncake/cli_bench.py"
    "/workspace/mooncake-integration/../python/mooncake/transfer_engine_topology_dump.py"
    "/workspace/mooncake-integration/../mooncake-wheel/mooncake/mooncake_connector_v1.py"
    "/workspace/mooncake-integration/../mooncake-wheel/mooncake/vllm_v1_proxy_server.py"
    )
endif()

if(CMAKE_INSTALL_COMPONENT STREQUAL "python" OR NOT CMAKE_INSTALL_COMPONENT)
  list(APPEND CMAKE_ABSOLUTE_DESTINATION_FILES
   "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/store/")
  if(CMAKE_WARN_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(WARNING "ABSOLUTE path INSTALL DESTINATION : ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  if(CMAKE_ERROR_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(FATAL_ERROR "ABSOLUTE path INSTALL DESTINATION forbidden (by caller): ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  file(INSTALL DESTINATION "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/store" TYPE DIRECTORY FILES "/workspace/mooncake-integration/../python/mooncake/store/" FILES_MATCHING REGEX "/[^/]*\\.py$")
endif()

if(CMAKE_INSTALL_COMPONENT STREQUAL "Unspecified" OR NOT CMAKE_INSTALL_COMPONENT)
  list(APPEND CMAKE_ABSOLUTE_DESTINATION_FILES
   "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/mooncake_store_service.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/mooncake_config.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/cli.py;/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/cli_client.py")
  if(CMAKE_WARN_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(WARNING "ABSOLUTE path INSTALL DESTINATION : ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  if(CMAKE_ERROR_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(FATAL_ERROR "ABSOLUTE path INSTALL DESTINATION forbidden (by caller): ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  file(INSTALL DESTINATION "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake" TYPE FILE FILES
    "/workspace/mooncake-integration/../mooncake-wheel/mooncake/mooncake_store_service.py"
    "/workspace/mooncake-integration/../python/mooncake/mooncake_config.py"
    "/workspace/mooncake-integration/../python/mooncake/cli.py"
    "/workspace/mooncake-integration/../python/mooncake/cli_client.py"
    )
endif()

if(CMAKE_INSTALL_COMPONENT STREQUAL "python" OR NOT CMAKE_INSTALL_COMPONENT)
  list(APPEND CMAKE_ABSOLUTE_DESTINATION_FILES
   "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/_store.cpython-314-x86_64-linux-gnu.so")
  if(CMAKE_WARN_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(WARNING "ABSOLUTE path INSTALL DESTINATION : ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  if(CMAKE_ERROR_ON_ABSOLUTE_INSTALL_DESTINATION)
    message(FATAL_ERROR "ABSOLUTE path INSTALL DESTINATION forbidden (by caller): ${CMAKE_ABSOLUTE_DESTINATION_FILES}")
  endif()
  file(INSTALL DESTINATION "/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake" TYPE MODULE FILES "/workspace/build-store/mooncake-integration/_store.cpython-314-x86_64-linux-gnu.so")
  if(EXISTS "$ENV{DESTDIR}/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/_store.cpython-314-x86_64-linux-gnu.so" AND
     NOT IS_SYMLINK "$ENV{DESTDIR}/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/_store.cpython-314-x86_64-linux-gnu.so")
    if(CMAKE_INSTALL_DO_STRIP)
      execute_process(COMMAND "/usr/bin/strip" "$ENV{DESTDIR}/root/.pyenv/versions/3.14.8/lib/python3.14/site-packages/mooncake/_store.cpython-314-x86_64-linux-gnu.so")
    endif()
  endif()
endif()

