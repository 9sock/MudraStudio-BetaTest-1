cmake_minimum_required(VERSION 3.16)
project(mudra_reflex LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Boost REQUIRED COMPONENTS system)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(SFML 3 REQUIRED COMPONENTS Graphics Window System)

add_executable(mudra_reflex mudra_ws.cpp)
target_link_libraries(mudra_reflex PRIVATE
    Boost::system
    nlohmann_json::nlohmann_json
    SFML::Graphics
    SFML::Window
    SFML::System
)
