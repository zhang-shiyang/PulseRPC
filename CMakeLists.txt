cmake_minimum_required(VERSION 3.14)
project(PulseRPC LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(JSONCPP REQUIRED jsoncpp)

# Transport backend selection: pulsenet (default) or muduo
set(RPC_TRANSPORT "pulsenet" CACHE STRING "Default RPC transport backend (pulsenet or muduo)")

# --- 1. PulseNet backend (prefer local sibling ../PulseNet, fallback to FetchContent v1.0.0) ---
set(PULSENET_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../PulseNet" CACHE PATH "Path to local PulseNet directory")
set(PULSENET_GIT_REPO "https://github.com/zhang-shiyang/PulseNet.git" CACHE STRING "PulseNet Git repository URL")
set(PULSENET_GIT_TAG "v1.0.0" CACHE STRING "PulseNet Git tag/branch for FetchContent")

set(PULSENET_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(PULSENET_BUILD_TESTS OFF CACHE BOOL "" FORCE)

set(RPC_HAS_PULSENET OFF)
if(EXISTS "${PULSENET_DIR}/CMakeLists.txt")
    message(STATUS "PulseNet: using local directory ${PULSENET_DIR}")
    add_subdirectory("${PULSENET_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/pulsenet_build")
    set(RPC_HAS_PULSENET ON)
elseif(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../pulsenet/CMakeLists.txt")
    message(STATUS "PulseNet: using local directory ${CMAKE_CURRENT_SOURCE_DIR}/../pulsenet")
    add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/../pulsenet" "${CMAKE_CURRENT_BINARY_DIR}/pulsenet_build")
    set(RPC_HAS_PULSENET ON)
elseif(RPC_TRANSPORT STREQUAL "pulsenet")
    include(FetchContent)
    message(STATUS "PulseNet: fetching ${PULSENET_GIT_REPO} (${PULSENET_GIT_TAG}) via FetchContent...")
    FetchContent_Declare(
        PulseNet
        GIT_REPOSITORY ${PULSENET_GIT_REPO}
        GIT_TAG ${PULSENET_GIT_TAG}
        GIT_SHALLOW TRUE
    )
    FetchContent_MakeAvailable(PulseNet)
    set(RPC_HAS_PULSENET ON)
endif()

if(RPC_HAS_PULSENET)
    add_library(rpc_core_pulsenet INTERFACE)
    target_compile_definitions(rpc_core_pulsenet INTERFACE RPC_USE_PULSENET)
    target_include_directories(rpc_core_pulsenet INTERFACE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${JSONCPP_INCLUDE_DIRS}
    )
    target_link_libraries(rpc_core_pulsenet INTERFACE
        pulsenet
        ${JSONCPP_LIBRARIES}
        Threads::Threads
    )
endif()

# --- 2. Muduo backend (optional when PulseNet is available, required if RPC_TRANSPORT=muduo) ---
set(MUDUO_ROOT "/usr/local" CACHE PATH "Muduo installation prefix")
find_path(MUDUO_INCLUDE_DIR muduo/net/TcpServer.h
    PATHS ${MUDUO_ROOT}/include /usr/local/include /usr/include
)
find_library(MUDUO_NET_LIB muduo_net
    PATHS ${MUDUO_ROOT}/lib /usr/local/lib /usr/lib
)
find_library(MUDUO_BASE_LIB muduo_base
    PATHS ${MUDUO_ROOT}/lib /usr/local/lib /usr/lib
)

set(RPC_HAS_MUDUO OFF)
if(MUDUO_INCLUDE_DIR AND MUDUO_NET_LIB AND MUDUO_BASE_LIB)
    set(RPC_HAS_MUDUO ON)
    add_library(rpc_core_muduo INTERFACE)
    target_include_directories(rpc_core_muduo INTERFACE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${MUDUO_INCLUDE_DIR}
        ${JSONCPP_INCLUDE_DIRS}
    )
    target_link_libraries(rpc_core_muduo INTERFACE
        ${MUDUO_NET_LIB}
        ${MUDUO_BASE_LIB}
        ${JSONCPP_LIBRARIES}
        Threads::Threads
    )
endif()

# --- 3. Select default rpc_core backend ---
add_library(rpc_core INTERFACE)
if(RPC_TRANSPORT STREQUAL "pulsenet" AND RPC_HAS_PULSENET)
    message(STATUS "PulseRPC default transport backend: PulseNet")
    target_link_libraries(rpc_core INTERFACE rpc_core_pulsenet)
elseif(RPC_HAS_MUDUO)
    message(STATUS "PulseRPC default transport backend: Muduo")
    target_link_libraries(rpc_core INTERFACE rpc_core_muduo)
elseif(RPC_HAS_PULSENET)
    message(STATUS "PulseRPC default transport backend: PulseNet (fallback)")
    target_link_libraries(rpc_core INTERFACE rpc_core_pulsenet)
else()
    message(FATAL_ERROR "Neither PulseNet nor Muduo was found!")
endif()

option(RPC_BUILD_EXAMPLES "Build RPC examples" ON)
if(RPC_BUILD_EXAMPLES)
    # 1. Direct RPC example
    add_executable(direct_rpc_server examples/direct_rpc/server.cpp)
    target_link_libraries(direct_rpc_server PRIVATE rpc_core)

    add_executable(direct_rpc_client examples/direct_rpc/client.cpp)
    target_link_libraries(direct_rpc_client PRIVATE rpc_core)

    # 2. Registry + Discovery RPC example
    add_executable(registry_server examples/registry_rpc/registry_server.cpp)
    target_link_libraries(registry_server PRIVATE rpc_core)

    add_executable(registry_rpc_server examples/registry_rpc/rpc_server.cpp)
    target_link_libraries(registry_rpc_server PRIVATE rpc_core)

    add_executable(registry_rpc_client examples/registry_rpc/rpc_client.cpp)
    target_link_libraries(registry_rpc_client PRIVATE rpc_core)

    # 3. Pub/Sub example
    add_executable(topic_broker_server examples/pubsub/broker_server.cpp)
    target_link_libraries(topic_broker_server PRIVATE rpc_core)

    add_executable(topic_publisher examples/pubsub/publisher.cpp)
    target_link_libraries(topic_publisher PRIVATE rpc_core)

    add_executable(topic_subscriber examples/pubsub/subscriber.cpp)
    target_link_libraries(topic_subscriber PRIVATE rpc_core)
endif()

option(RPC_BUILD_TESTS "Build RPC unit and integration tests" ON)
if(RPC_BUILD_TESTS)
    add_executable(phase2_test tests/phase2_test.cpp)
    target_link_libraries(phase2_test PRIVATE rpc_core)

    add_executable(phase3_test tests/phase3_test.cpp)
    target_link_libraries(phase3_test PRIVATE rpc_core)

    add_executable(security_audit_test tests/security_audit_test.cpp)
    target_link_libraries(security_audit_test PRIVATE rpc_core)

    add_executable(resilience_test tests/resilience_test.cpp)
    target_link_libraries(resilience_test PRIVATE rpc_core)
endif()

option(RPC_BUILD_BENCHMARKS "Build RPC benchmarks" ON)
if(RPC_BUILD_BENCHMARKS)
    add_executable(rpc_bench benchmarks/rpc_bench.cpp)
    target_link_libraries(rpc_bench PRIVATE rpc_core)

    if(RPC_HAS_PULSENET)
        add_executable(rpc_bench_pulsenet benchmarks/rpc_bench.cpp)
        target_link_libraries(rpc_bench_pulsenet PRIVATE rpc_core_pulsenet)
    endif()
    if(RPC_HAS_MUDUO)
        add_executable(rpc_bench_muduo benchmarks/rpc_bench.cpp)
        target_link_libraries(rpc_bench_muduo PRIVATE rpc_core_muduo)
    endif()
endif()

option(RPC_BUILD_APPS "Build applications on top of RPC" ON)
if(RPC_BUILD_APPS)
    add_executable(config_server apps/config_center/config_server.cpp)
    target_link_libraries(config_server PRIVATE rpc_core)

    add_executable(config_cli apps/config_center/config_cli.cpp)
    target_link_libraries(config_cli PRIVATE rpc_core)

    add_executable(config_center_test apps/config_center/config_center_test.cpp)
    target_link_libraries(config_center_test PRIVATE rpc_core)

    add_executable(config_web_gateway apps/config_center/config_web_gateway.cpp)
    target_link_libraries(config_web_gateway PRIVATE rpc_core)
endif()
