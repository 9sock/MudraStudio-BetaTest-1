#include <SFML/Graphics.hpp>

#include <boost/asio.hpp>
#include <boost/beast.hpp>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace net = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = net::ip::tcp;
using json = nlohmann::json;
using Clock = std::chrono::steady_clock;

struct MudraEvent
{
    enum class Type
    {
        Tap,
        LinkStatus,
        BandStatus,
        Notice
    };

    Type type;
    bool connected = false;
    std::string message;
};

class MudraClient
{
    using WebSocket = websocket::stream<beast::tcp_stream>;

public:
    ~MudraClient()
    {
        stop();
    }

    void start()
    {
        net::post(ioc_, [this] { connect(); });
        worker_ = std::thread([this] { ioc_.run(); });
    }

    std::vector<MudraEvent> take_events()
    {
        std::vector<MudraEvent> events;
        std::lock_guard<std::mutex> lock(events_mutex_);
        events.assign(events_.begin(), events_.end());
        events_.clear();
        return events;
    }

    void stop()
    {
        if (!worker_.joinable()) {
            return;
        }

        std::promise<void> stopped;
        auto finished = stopped.get_future();
        net::post(ioc_, [this, &stopped] {
            stopping_ = true;
            resolver_.cancel();
            boost::system::error_code ignored;
            status_timer_.cancel();
            reconnect_timer_.cancel();
            if (socket_) {
                beast::get_lowest_layer(*socket_).socket().cancel(ignored);
                beast::get_lowest_layer(*socket_).socket().close(ignored);
            }
            stopped.set_value();
        });

        finished.wait();
        ioc_.stop();
        worker_.join();
    }

private:
    void push_event(MudraEvent event)
    {
        std::lock_guard<std::mutex> lock(events_mutex_);
        events_.push_back(std::move(event));
    }

    void connect()
    {
        if (stopping_ || suppress_reconnect_) {
            return;
        }

        ++generation_;
        const auto attempt = generation_;
        buffer_.consume(buffer_.size());
        socket_ = std::make_unique<WebSocket>(ioc_);

        resolver_.async_resolve("127.0.0.1", "8766",
            [this, attempt](const boost::system::error_code& error,
                            const tcp::resolver::results_type& endpoints) {
                if (attempt != generation_) {
                    return;
                }
                if (error) {
                    fail(attempt, error);
                    return;
                }

                beast::get_lowest_layer(*socket_).expires_after(
                    std::chrono::seconds(10));
                beast::get_lowest_layer(*socket_).async_connect(endpoints,
                    [this, attempt](const boost::system::error_code& connect_error,
                                    const tcp::endpoint&) {
                        if (attempt != generation_) {
                            return;
                        }
                        if (connect_error) {
                            fail(attempt, connect_error);
                            return;
                        }

                        beast::get_lowest_layer(*socket_).expires_after(
                            std::chrono::seconds(10));
                        socket_->set_option(
                            websocket::stream_base::timeout::suggested(
                                beast::role_type::client));
                        socket_->async_handshake("127.0.0.1:8766", "/",
                            [this, attempt](const boost::system::error_code& handshake_error) {
                                if (attempt != generation_) {
                                    return;
                                }
                                if (handshake_error) {
                                    fail(attempt, handshake_error);
                                    return;
                                }

                                beast::get_lowest_layer(*socket_).expires_never();
                                link_connected_ = true;
                                reconnect_scheduled_ = false;
                                reconnect_index_ = 0;
                                push_event({MudraEvent::Type::LinkStatus, true,
                                    "Mudra Link connected; checking band"});

                                send_command({{"command", "get_status"}}, attempt);
                                send_command(
                                    {{"command", "subscribe"}, {"signal", "gesture"}},
                                    attempt);
                                poll_status(attempt);
                                read_message(attempt);
                            });
                    });
            });
    }

    void send_command(const json& command, std::uint64_t attempt)
    {
        if (attempt != generation_ || !link_connected_ || !socket_) {
            return;
        }

        auto text = std::make_shared<std::string>(command.dump());
        const bool write_in_progress = !outgoing_.empty();
        outgoing_.push_back(std::move(text));
        if (!write_in_progress) {
            write_next(attempt);
        }
    }

    void write_next(std::uint64_t attempt)
    {
        if (attempt != generation_ || outgoing_.empty() || !socket_) {
            return;
        }

        const auto text = outgoing_.front();
        socket_->async_write(net::buffer(*text),
            [this, attempt, text](const boost::system::error_code& error,
                                  std::size_t) {
                if (attempt != generation_) {
                    return;
                }
                if (error) {
                    fail(attempt, error);
                    return;
                }

                outgoing_.pop_front();
                if (!outgoing_.empty()) {
                    write_next(attempt);
                }
            });
    }

    void read_message(std::uint64_t attempt)
    {
        if (attempt != generation_ || !socket_) {
            return;
        }

        socket_->async_read(buffer_,
            [this, attempt](const boost::system::error_code& error, std::size_t) {
                if (attempt != generation_) {
                    return;
                }
                if (error) {
                    fail(attempt, error);
                    return;
                }

                const std::string text = beast::buffers_to_string(buffer_.data());
                buffer_.consume(buffer_.size());
                try {
                    handle_message(json::parse(text), attempt);
                } catch (const json::exception& parse_error) {
                    push_event({MudraEvent::Type::Notice, false,
                        std::string("Invalid message from Mudra Link: ")
                            + parse_error.what()});
                }

                if (!suppress_reconnect_) {
                    read_message(attempt);
                }
            });
    }

    void handle_message(const json& message, std::uint64_t attempt)
    {
        if (!message.is_object()) {
            return;
        }

        const std::string type = message.value("type", std::string{});
        const json data = message.value("data", json::object());

        if (type == "gesture" && data.is_object()) {
            if (data.value("type", std::string{}) == "tap") {
                push_event({MudraEvent::Type::Tap, false, {}});
            }
            return;
        }

        if (type == "status" && data.is_object()) {
            const json device = data.value("device", json::object());
            const json firmware = device.value("firmware", json(nullptr));
            const json serial = device.value("serial_number", json(nullptr));
            const bool connected = !firmware.is_null() && !serial.is_null();

            std::string status = connected ? "Mudra band connected" : "Band not connected";
            if (connected) {
                status += " (";
                status += device.value("hand", std::string("hand unknown"));
                status += ")";
            }
            push_event({MudraEvent::Type::BandStatus, connected, std::move(status)});

            if (have_band_status_ && connected && !band_connected_) {
                send_command(
                    {{"command", "subscribe"}, {"signal", "gesture"}}, attempt);
            }
            have_band_status_ = true;
            band_connected_ = connected;
            return;
        }

        if (type == "error" && data.is_object()) {
            const std::string code = data.value("error", std::string{});
            const std::string details = data.value("message", std::string{});
            if (code == "client_already_connected") {
                suppress_reconnect_ = true;
                link_connected_ = false;
                boost::system::error_code ignored;
                reconnect_timer_.cancel();
                status_timer_.cancel();
                if (socket_) {
                    beast::get_lowest_layer(*socket_).socket().close(ignored);
                }
                push_event({MudraEvent::Type::LinkStatus, false,
                    "Mudra Link is already in use by another client"});
            } else {
                push_event({MudraEvent::Type::Notice, false,
                    "Mudra error: " + code + (details.empty() ? "" : " - " + details)});
            }
        }
    }

    void poll_status(std::uint64_t attempt)
    {
        status_timer_.expires_after(std::chrono::seconds(2));
        status_timer_.async_wait([this, attempt](const boost::system::error_code& error) {
            if (error || attempt != generation_ || !link_connected_) {
                return;
            }
            send_command({{"command", "get_status"}}, attempt);
            poll_status(attempt);
        });
    }

    void fail(std::uint64_t attempt, const boost::system::error_code& error)
    {
        if (attempt != generation_ || stopping_ || suppress_reconnect_
            || reconnect_scheduled_) {
            return;
        }

        link_connected_ = false;
        reconnect_scheduled_ = true;
        outgoing_.clear();
        boost::system::error_code ignored;
        status_timer_.cancel();
        if (socket_) {
            beast::get_lowest_layer(*socket_).socket().close(ignored);
        }
        push_event({MudraEvent::Type::LinkStatus, false,
            "Mudra Link disconnected; reconnecting (" + error.message() + ")"});

        static constexpr std::array<int, 4> delays_seconds{1, 2, 5, 10};
        const auto delay = delays_seconds[
            std::min(reconnect_index_, delays_seconds.size() - 1)];
        if (reconnect_index_ < delays_seconds.size() - 1) {
            ++reconnect_index_;
        }

        reconnect_timer_.expires_after(std::chrono::seconds(delay));
        reconnect_timer_.async_wait(
            [this](const boost::system::error_code& timer_error) {
                if (!timer_error && !stopping_ && !suppress_reconnect_) {
                    reconnect_scheduled_ = false;
                    connect();
                }
            });
    }

    net::io_context ioc_;
    tcp::resolver resolver_{ioc_};
    net::steady_timer status_timer_{ioc_};
    net::steady_timer reconnect_timer_{ioc_};
    std::unique_ptr<WebSocket> socket_;
    beast::flat_buffer buffer_;
    std::deque<std::shared_ptr<std::string>> outgoing_;
    std::thread worker_;
    std::mutex events_mutex_;
    std::deque<MudraEvent> events_;
    std::uint64_t generation_ = 0;
    std::size_t reconnect_index_ = 0;
    bool link_connected_ = false;
    bool band_connected_ = false;
    bool have_band_status_ = false;
    bool reconnect_scheduled_ = false;
    bool suppress_reconnect_ = false;
    bool stopping_ = false;
};

bool load_font(sf::Font& font)
{
    const std::vector<std::string> candidates{
        "/System/Library/Fonts/Supplemental/Arial.ttf",
        "/System/Library/Fonts/Supplemental/Verdana.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "C:/Windows/Fonts/arial.ttf"
    };

    for (const auto& path : candidates) {
        if (std::filesystem::exists(path) && font.openFromFile(path)) {
            return true;
        }
    }
    return false;
}

int main()
{
    constexpr unsigned int window_width = 960;
    constexpr unsigned int window_height = 640;
    constexpr float dot_radius = 28.0f;

    sf::Font font;
    if (!load_font(font)) {
        std::cerr << "Could not find a system font. Install Arial or DejaVu Sans "
                     "and try again.\n";
        return 1;
    }

    sf::RenderWindow window(
        sf::VideoMode({window_width, window_height}), "Mudra Reflex");
    window.setFramerateLimit(60);

    sf::Text title(font, "MUDRA REFLEX", 30);
    title.setFillColor(sf::Color(242, 245, 252));
    title.setPosition({30.0f, 20.0f});

    sf::Text score_text(font, "Score: 0", 22);
    score_text.setFillColor(sf::Color(225, 231, 244));
    score_text.setPosition({30.0f, 65.0f});

    sf::Text hits_text(font, "Hits: 0", 22);
    hits_text.setFillColor(sf::Color(225, 231, 244));
    hits_text.setPosition({200.0f, 65.0f});

    sf::Text reaction_text(font, "Reaction: --", 22);
    reaction_text.setFillColor(sf::Color(225, 231, 244));
    reaction_text.setPosition({350.0f, 65.0f});

    sf::Text status_text(font, "Connecting to Mudra Link...", 18);
    status_text.setFillColor(sf::Color(160, 190, 220));
    status_text.setPosition({30.0f, 112.0f});

    sf::Text help_text(font, "Tap the red dot or click it. Mudra tap works anywhere in the window.",
        16);
    help_text.setFillColor(sf::Color(165, 174, 193));
    help_text.setPosition({30.0f, 595.0f});

    MudraClient mudra;
    mudra.start();

    std::mt19937 random_engine(std::random_device{}());
    std::uniform_int_distribution<int> wait_seconds(1, 10);
    bool target_visible = false;
    sf::Vector2f target_center;
    Clock::time_point target_shown_at;
    Clock::time_point next_target_at =
        Clock::now() + std::chrono::seconds(wait_seconds(random_engine));
    int score = 0;
    int hits = 0;
    long long last_reaction_ms = -1;

    const auto spawn_target = [&] {
        const auto size = window.getSize();
        const float max_x = std::max(
            dot_radius + 24.0f, static_cast<float>(size.x) - dot_radius - 24.0f);
        const float max_y = std::max(
            170.0f, static_cast<float>(size.y) - dot_radius - 36.0f);
        std::uniform_real_distribution<float> x_position(dot_radius + 24.0f, max_x);
        std::uniform_real_distribution<float> y_position(160.0f, max_y);
        target_center = {x_position(random_engine), y_position(random_engine)};
        target_shown_at = Clock::now();
        target_visible = true;
    };

    const auto hit_target = [&] {
        if (!target_visible) {
            return;
        }

        const auto now = Clock::now();
        last_reaction_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                now - target_shown_at).count();
        const int points = std::max(
            1, 1000 - static_cast<int>(last_reaction_ms / 10));
        score += points;
        ++hits;
        target_visible = false;
        next_target_at = now + std::chrono::seconds(wait_seconds(random_engine));
    };

    while (window.isOpen()) {
        for (const auto& event : mudra.take_events()) {
            switch (event.type) {
            case MudraEvent::Type::Tap:
                hit_target();
                break;
            case MudraEvent::Type::LinkStatus:
            case MudraEvent::Type::BandStatus:
            case MudraEvent::Type::Notice:
                status_text.setString(event.message);
                status_text.setFillColor(event.connected
                    ? sf::Color(125, 225, 170)
                    : sf::Color(240, 178, 112));
                break;
            }
        }

        while (const auto event = window.pollEvent()) {
            if (event->is<sf::Event::Closed>()) {
                window.close();
            } else if (const auto* mouse =
                           event->getIf<sf::Event::MouseButtonPressed>()) {
                if (mouse->button == sf::Mouse::Button::Left && target_visible) {
                    const float dx = static_cast<float>(mouse->position.x)
                        - target_center.x;
                    const float dy = static_cast<float>(mouse->position.y)
                        - target_center.y;
                    if (dx * dx + dy * dy <= dot_radius * dot_radius) {
                        hit_target();
                    }
                }
            }
        }

        if (!target_visible && Clock::now() >= next_target_at) {
            spawn_target();
        }

        score_text.setString("Score: " + std::to_string(score));
        hits_text.setString("Hits: " + std::to_string(hits));
        reaction_text.setString(last_reaction_ms < 0
            ? "Reaction: --"
            : "Reaction: " + std::to_string(last_reaction_ms) + " ms");

        window.clear(sf::Color(20, 24, 35));
        window.draw(title);
        window.draw(score_text);
        window.draw(hits_text);
        window.draw(reaction_text);
        window.draw(status_text);
        window.draw(help_text);

        if (target_visible) {
            sf::CircleShape glow(dot_radius + 7.0f);
            glow.setOrigin({dot_radius + 7.0f, dot_radius + 7.0f});
            glow.setPosition(target_center);
            glow.setFillColor(sf::Color(255, 65, 77, 55));
            window.draw(glow);

            sf::CircleShape dot(dot_radius);
            dot.setOrigin({dot_radius, dot_radius});
            dot.setPosition(target_center);
            dot.setFillColor(sf::Color(245, 55, 70));
            window.draw(dot);
        }

        window.display();
    }

    mudra.stop();
    return 0;
}
