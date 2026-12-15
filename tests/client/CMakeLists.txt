cmake_minimum_required(VERSION 3.16...4.1)
project(xrce_test_client LANGUAGES C)

option(XRCE_TEST_CLIENT_SUPERBUILD "Download and build the pinned client libraries first." ON)

if(XRCE_TEST_CLIENT_SUPERBUILD)
    include(ExternalProject)

    if(CMAKE_INSTALL_PREFIX_INITIALIZED_TO_DEFAULT)
        set(CMAKE_INSTALL_PREFIX "${CMAKE_BINARY_DIR}/install" CACHE PATH "" FORCE)
    endif()
    if(NOT CMAKE_BUILD_TYPE)
        set(CMAKE_BUILD_TYPE Release)
    endif()
    if(POLICY CMP0135)
        cmake_policy(SET CMP0135 NEW)
    endif()

    set(deps_prefix "${CMAKE_BINARY_DIR}/deps")
    set(common_args
        -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}
        -DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}
        -DCMAKE_PREFIX_PATH=${deps_prefix}
        -DBUILD_SHARED_LIBS=OFF
    )

    # The Micro XRCE-DDS Client revision that PX4's fork matches apart from its
    # clock source, and the Micro-CDR release (v2.0.1) that revision requires.
    ExternalProject_Add(microcdr
        URL https://github.com/eProsima/Micro-CDR/archive/3d1b17703c7cf4f22def2910bc845bdb5152d7b5.tar.gz
        URL_HASH SHA256=563277a90c2f10a08dead8c2474ecf1737cc788c0776b1fd2386f72908dfd9db
        CMAKE_ARGS ${common_args}
            -DCMAKE_INSTALL_PREFIX=${deps_prefix}
            -DUCDR_SUPERBUILD=OFF
            -DUCDR_ISOLATED_INSTALL=OFF
    )
    ExternalProject_Add(microxrcedds_client
        URL https://github.com/eProsima/Micro-XRCE-DDS-Client/archive/70924f28b4ce1e0251f5119a0bca610ad06413bb.tar.gz
        URL_HASH SHA256=8f6c5f9ec5183683bc8d2f61d0daa19d0f42c21a20d8d2fad99a7106625c6645
        DEPENDS microcdr
        CMAKE_ARGS ${common_args}
            -DCMAKE_INSTALL_PREFIX=${deps_prefix}
            -DUCLIENT_SUPERBUILD=OFF
            -DUCLIENT_PROFILE_TCP=OFF
            -DUCLIENT_PROFILE_DISCOVERY=OFF
            -DUCLIENT_PROFILE_CUSTOM_TRANSPORT=OFF
            -DUCLIENT_PLATFORM_POSIX=ON
    )
    ExternalProject_Add(xrce_test_client
        SOURCE_DIR ${CMAKE_CURRENT_SOURCE_DIR}
        DEPENDS microxrcedds_client
        BUILD_ALWAYS TRUE
        CMAKE_ARGS ${common_args}
            -DCMAKE_INSTALL_PREFIX=${CMAKE_INSTALL_PREFIX}
            -DXRCE_TEST_CLIENT_SUPERBUILD=OFF
    )
    return()
endif()

find_package(microxrcedds_client 2.4.0 EXACT REQUIRED)

add_executable(xrce-test-client main.c)
set_target_properties(xrce-test-client PROPERTIES C_STANDARD 11 C_STANDARD_REQUIRED ON C_EXTENSIONS OFF)
target_compile_options(xrce-test-client PRIVATE -Wall -Wextra)
target_link_libraries(xrce-test-client PRIVATE microxrcedds_client)
install(TARGETS xrce-test-client RUNTIME DESTINATION bin)
