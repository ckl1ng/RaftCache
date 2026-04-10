cmake_minimum_required(VERSION 3.10)
project(CacheSystem VERSION 1.0 LANGUAGES CXX)

# 1. 设置 C++ 标准
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 2. 编译选项优化
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -Wall -Wextra")

# 3. 寻找依赖库
find_package(Threads REQUIRED)
find_package(Protobuf REQUIRED)
find_package(gRPC REQUIRED)

# 获取编译器插件路径，用于生成 gRPC 代码
find_program(_PROTOBUF_PROTOC protoc)
find_program(_GRPC_CPP_PLUGIN_EXECUTABLE grpc_cpp_plugin)

# 4. 指定头文件包含目录
# 注意：我们要增加一个 ${CMAKE_CURRENT_BINARY_DIR}，因为生成的 pb.h 在那里
include_directories(
    ${PROJECT_SOURCE_DIR}/include
    ${CMAKE_CURRENT_BINARY_DIR}
)

# 5. 处理 .proto 文件生成代码
# 定义生成的源文件变量
set(PROTO_SRC "${PROJECT_SOURCE_DIR}/raft.proto")
set(GEN_PROTO_SRC "${CMAKE_CURRENT_BINARY_DIR}/raft.pb.cc")
set(GEN_PROTO_HDR "${CMAKE_CURRENT_BINARY_DIR}/raft.pb.h")
set(GEN_GRPC_SRC "${CMAKE_CURRENT_BINARY_DIR}/raft.grpc.pb.cc")
set(GEN_GRPC_HDR "${CMAKE_CURRENT_BINARY_DIR}/raft.grpc.pb.h")

# 自定义命令：调用 protoc 生成 .cc 和 .h
add_custom_command(
      OUTPUT "${GEN_PROTO_SRC}" "${GEN_PROTO_HDR}" "${GEN_GRPC_SRC}" "${GEN_GRPC_HDR}"
      COMMAND ${_PROTOBUF_PROTOC}
      ARGS --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
           --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
           --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
           -I "${PROJECT_SOURCE_DIR}"
           "${PROTO_SRC}"
      DEPENDS "${PROTO_SRC}"
)

# 6. 生成可执行文件
# 我们需要把生成的 .cc 文件也加入编译列表
add_executable(CacheBenchmark 
    src/main.cpp 
    ${GEN_PROTO_SRC} 
    ${GEN_GRPC_SRC}
)

# 7. 链接所有必要的库
target_link_libraries(CacheBenchmark PRIVATE 
    Threads::Threads
    gRPC::grpc++
    protobuf::libprotobuf
)