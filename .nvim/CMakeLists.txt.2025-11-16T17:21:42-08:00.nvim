cmake_minimum_required(VERSION 3.14)

project(
  SimpleMapReduce
  VERSION 1.0
  DESCRIPTION "A10"
  LANGUAGES C)

file(GLOB SOURCES "src/*.c")
add_executable(mapreduce ${SOURCES})

set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -g")

include(FetchContent)
FetchContent_Declare(
  uthash
  GIT_REPOSITORY https://github.com/troydhanson/uthash.git
  GIT_TAG master
)
FetchContent_MakeAvailable(uthash)

target_include_directories(mapreduce PRIVATE include ${uthash_SOURCE_DIR}/src)
