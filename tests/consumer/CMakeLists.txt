cmake_minimum_required(VERSION 3.25)
project(fyg_consumer LANGUAGES CXX)

find_package(fyg CONFIG REQUIRED)
add_executable(fyg_consumer main.cpp)
target_link_libraries(fyg_consumer PRIVATE fyg::fyg)