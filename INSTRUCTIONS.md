# Mudra Reflex

Mudra Reflex is a small C++17 2D reaction game built with SFML 3. A red dot appears at a random location after a random delay of 1–10 seconds. Hit it with a Mudra tap gesture or click directly on it with the mouse. Faster hits earn more points.

## Requirements

- A C++17 compiler, CMake, Boost (including Beast and System), nlohmann/json, and SFML 3.
- Mudra Link running on this same computer for band input. Mouse input works even when Mudra Link or the band is unavailable.

On macOS with Homebrew, install the build dependencies with:

```sh
brew install cmake boost nlohmann-json sfml
```

The project also needs a system font. The game checks common macOS, Linux, and Windows font paths for Arial, Verdana, or DejaVu Sans.

## Build and run

Run these commands in Terminal from the project folder (the folder containing `CMakeLists.txt`):

```sh
cmake -S . -B build
cmake --build build
./build/mudra_reflex
```

The first command configures the project, the second compiles it, and the third launches the game. Keep Mudra Link running to use the band. Close the game window to exit.

## Game rules

- Only one red dot is active at a time. After a hit, the next dot appears after a new random 1–10 second delay.
- A Mudra `tap` gesture hits the visible dot wherever it is on screen. Mouse clicks count only when the click lands on the dot.
- Each hit adds `max(1, 1000 - reaction_time_ms / 10)` points. The reaction timer starts when the dot appears. The game shows total score, hit count, and the last reaction time.
- If Mudra Link is not running, the game keeps trying to reconnect while mouse play remains available.

## WebSocket details

- Endpoint: `ws://127.0.0.1:8766`. Mudra Link must run on the same computer; do not append `/events`.
- The server sends no initial message. The game requests `get_status` when connected and polls every 2 seconds.
- It subscribes to the `gesture` signal and uses only frames whose `data.type` is `tap`.
- A paired band is considered connected only when both `device.firmware` and `device.serial_number` in the status response are non-null. A WebSocket connection alone does not mean a band is paired.
- The service accepts only one client. If the server reports `client_already_connected`, close the other Mudra client; this game will not retry that error.
- On other connection failures, the game retries after 1, 2, 5, and then 10 seconds.

The protocol uses JSON text frames. A gesture tap looks like:

```json
{"type":"gesture","data":{"type":"tap"},"timestamp":1234567890}
```

To try the game without a band, click the red dot with your mouse. Mouse play is also useful if you want to confirm the game works before starting Mudra Link.
