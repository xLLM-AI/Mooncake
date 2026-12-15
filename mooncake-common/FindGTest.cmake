include_guard(GLOBAL)

include(FetchContent)

if(POLICY CMP0135)
  cmake_policy(SET CMP0135 NEW)
endif()

# Keep test builds independent of the host distribution and Python environment.
# In particular, manylinux images may expose headers from /opt/conda while
# dependencies.sh installs an incompatible system gtest library.
set(BUILD_GMOCK
    OFF
    CACHE BOOL "Build GoogleMock" FORCE)
set(INSTALL_GTEST
    OFF
    CACHE BOOL "Install GoogleTest" FORCE)

set(GOOGLETEST_VERSION 1.17.0)
FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://gitcode.com/gh_mirrors/go/googletest.git
  GIT_TAG v${GOOGLETEST_VERSION}
  GIT_SHALLOW TRUE
  UPDATE_DISCONNECTED TRUE
  PATCH_COMMAND
    sh -c
    "git rev-parse HEAD | grep -Fxq 52eb8108c5bdec04579160ae17225d66034bd723")

FetchContent_MakeAvailable(googletest)
