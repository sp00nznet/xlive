cmake_minimum_required(VERSION 3.20)
project(xlive_client LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_library(xlive STATIC xlive.cpp)
target_include_directories(xlive PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

if(WIN32)
    target_link_libraries(xlive PRIVATE ws2_32)
endif()
