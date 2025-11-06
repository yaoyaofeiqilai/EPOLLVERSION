cmake_minimum_required(VERSION 3.16)
project(EPOLLVERSION2)

set(EXECUTABLE_OUTPUT_PATH ${PROJECT_SOURCE_DIR}/bin)
add_executable(server ${PROJECT_SOURCE_DIR}/server.cpp)
add_executable(client ${PROJECT_SOURCE_DIR}/client.cpp)
target_link_libraries(server pthread)
target_link_libraries(client pthread)