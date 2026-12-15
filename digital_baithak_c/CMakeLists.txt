cmake_minimum_required(VERSION 3.20)
project(digital_baithak C)
if(NOT WIN32)
  message(FATAL_ERROR "Digital Baithak C currently targets Windows.")
endif()
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
add_executable(
  digital_baithak
  src/main.c
  src/name_prompt.c
  src/gui.c
  src/protocol.c
  src/transport.c
  src/membership.c
  src/chat.c
  src/storage.c
  src/json.c
  src/sha256.c
  src/firewall.c
)
if(WIN32)
  target_link_libraries(digital_baithak PRIVATE ws2_32 bcrypt gdi32 user32 comdlg32 comctl32 shell32 advapi32 dwmapi)
  target_compile_definitions(digital_baithak PRIVATE _CRT_SECURE_NO_WARNINGS WIN32_LEAN_AND_MEAN)
endif()
enable_testing()
add_executable(test_protocol tests/test_protocol.c src/protocol.c src/sha256.c)
target_link_libraries(test_protocol PRIVATE bcrypt)
target_compile_options(test_protocol PRIVATE "$<$<C_COMPILER_ID:MSVC>:/UNDEBUG>" "$<$<NOT:$<C_COMPILER_ID:MSVC>>:-UNDEBUG>")
add_test(NAME protocol COMMAND test_protocol)
add_executable(
  test_storage
  tests/test_storage.c
  src/storage.c
  src/sha256.c
  src/json.c
  src/protocol.c
  src/transport.c
  src/membership.c
  src/chat.c
)
target_link_libraries(test_storage PRIVATE bcrypt ws2_32)
target_compile_definitions(test_storage PRIVATE _CRT_SECURE_NO_WARNINGS WIN32_LEAN_AND_MEAN)
target_compile_options(test_storage PRIVATE "$<$<C_COMPILER_ID:MSVC>:/UNDEBUG>" "$<$<NOT:$<C_COMPILER_ID:MSVC>>:-UNDEBUG>")
add_test(NAME storage COMMAND test_storage)
add_executable(
  test_network
  tests/test_network.c
  src/protocol.c
  src/transport.c
  src/membership.c
  src/chat.c
  src/json.c
)
target_link_libraries(test_network PRIVATE ws2_32)
target_compile_definitions(test_network PRIVATE _CRT_SECURE_NO_WARNINGS WIN32_LEAN_AND_MEAN)
target_compile_options(test_network PRIVATE "$<$<C_COMPILER_ID:MSVC>:/UNDEBUG>" "$<$<NOT:$<C_COMPILER_ID:MSVC>>:-UNDEBUG>")
if(MSVC)
  target_link_options(test_network PRIVATE "/STACK:4194304")
endif()
add_test(NAME network COMMAND test_network)
add_executable(
  test_discovery
  tests/test_discovery.c
  src/protocol.c
  src/transport.c
  src/membership.c
  src/json.c
)
target_link_libraries(test_discovery PRIVATE ws2_32)
target_compile_definitions(test_discovery PRIVATE _CRT_SECURE_NO_WARNINGS WIN32_LEAN_AND_MEAN)
target_compile_options(test_discovery PRIVATE "$<$<C_COMPILER_ID:MSVC>:/UNDEBUG>" "$<$<NOT:$<C_COMPILER_ID:MSVC>>:-UNDEBUG>")
add_test(NAME discovery COMMAND test_discovery)
add_executable(
  test_two_peer_file
  tests/test_two_peer_file.c
  src/protocol.c
  src/transport.c
  src/membership.c
  src/storage.c
  src/chat.c
  src/json.c
  src/sha256.c
)
target_link_libraries(test_two_peer_file PRIVATE ws2_32 bcrypt)
target_compile_definitions(test_two_peer_file PRIVATE _CRT_SECURE_NO_WARNINGS WIN32_LEAN_AND_MEAN)
target_compile_options(test_two_peer_file PRIVATE "$<$<C_COMPILER_ID:MSVC>:/UNDEBUG>" "$<$<NOT:$<C_COMPILER_ID:MSVC>>:-UNDEBUG>")
add_test(NAME two_peer_file COMMAND test_two_peer_file)
set_tests_properties(two_peer_file PROPERTIES TIMEOUT 120)
add_executable(
  test_transfer
  tests/test_transfer.c
  src/protocol.c
  src/transport.c
  src/membership.c
  src/chat.c
  src/storage.c
  src/json.c
  src/sha256.c
)
target_link_libraries(test_transfer PRIVATE ws2_32 bcrypt)
target_compile_definitions(test_transfer PRIVATE _CRT_SECURE_NO_WARNINGS WIN32_LEAN_AND_MEAN)
target_compile_options(test_transfer PRIVATE "$<$<C_COMPILER_ID:MSVC>:/UNDEBUG>" "$<$<NOT:$<C_COMPILER_ID:MSVC>>:-UNDEBUG>")
add_test(NAME transfer COMMAND test_transfer)
set_tests_properties(transfer PROPERTIES TIMEOUT 120)
