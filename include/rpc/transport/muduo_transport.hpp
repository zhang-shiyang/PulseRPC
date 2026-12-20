#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include <muduo/net/Buffer.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/EventLoopThread.h>
#include <muduo/net/TcpClient.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TcpServer.h>

#include "rpc/common/logger.hpp"
#include "rpc/protocol/lv_codec.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    class MuduoBuffer : public BaseBuffer
    {
    public:
        using ptr = std::shared_ptr<MuduoBuffer>;

        explicit MuduoBuffer(muduo::net::Buffer *buf) : _buf(buf) {}

        size_t readableSize() override
        {
            return _buf->readableBytes();
        }

        int32_t peekInt32() override
        {
            return _buf->peekInt32();
        }

        void retrieveInt32() override
        {
            _buf->retrieveInt32();
        }

        int32_t readInt32() override
        {
            return _buf->readInt32();
        }

        std::string retrieveAsString(size_t len) override
        {
            return _buf->retrieveAsString(len);
        }

    private:
        muduo::net::Buffer *_buf;
    };

    class BufferFactory
    {
    public:
        template <typename... Args>
        static BaseBuffer::ptr create(Args &&...args)
        {
            return std::make_shared<MuduoBuffer>(std::forward<Args>(args)...);
        }
    };

    class MuduoConnection : public BaseConnection
    {
    public:
        using ptr = std::shared_ptr<MuduoConnection>;

        MuduoConnection(const muduo::net::TcpConnectionPtr &conn, const BaseProtocol::ptr &protocol)
            : _protocol(protocol), _conn(conn) {}

        bool send(const BaseMessage::ptr &msg) override
        {
            if (!_conn || !_conn->connected())
            {
                return false;
            }
            std::string body = _protocol->serialize(msg);
            if (body.empty())
            {
                return false;
            }
            _conn->send(body);
            return true;
        }

        void shutdown() override
        {
            _conn->shutdown();
        }

        bool connected() override
        {
            return _conn->connected();
        }

    private:
        BaseProtocol::ptr _protocol;
        muduo::net::TcpConnectionPtr _conn;
    };

    class ConnectionFactory
    {
    public:
        template <typename... Args>
        static BaseConnection::ptr create(Args &&...args)
        {
            return std::make_shared<MuduoConnection>(std::forward<Args>(args)...);
        }
    };

    class MuduoServer : public BaseServer
    {
    public:
        using ptr = std::shared_ptr<MuduoServer>;

        explicit MuduoServer(int port, int io_threads = 0)
            : _protocol(ProtocolFactory::create()),
              _server(&_baseloop, muduo::net::InetAddress("0.0.0.0", port), "MuduoServer",
                      muduo::net::TcpServer::kReusePort)
        {
            if (io_threads > 0)
            {
                _server.setThreadNum(io_threads);
            }
        }

        void start() override
        {
            _server.setConnectionCallback(
                std::bind(&MuduoServer::onConnection, this, std::placeholders::_1));
            _server.setMessageCallback(
                std::bind(&MuduoServer::onMessage, this,
                          std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _server.start();
            _baseloop.loop();
        }

    private:
        void onConnection(const muduo::net::TcpConnectionPtr &conn)
        {
            if (conn->connected())
            {
                DLOG("Server connection established: %s", conn->peerAddress().toIpPort().c_str());
                auto muduo_conn = ConnectionFactory::create(conn, _protocol);
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    _conns[conn] = muduo_conn;
                }
                if (_cb_connection)
                {
                    _cb_connection(muduo_conn);
                }
            }
            else
            {
                DLOG("Server connection closed: %s", conn->peerAddress().toIpPort().c_str());
                BaseConnection::ptr muduo_conn;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(conn);
                    if (it == _conns.end())
                    {
                        return;
                    }
                    muduo_conn = it->second;
                    _conns.erase(it);
                }
                if (_cb_close)
                {
                    _cb_close(muduo_conn);
                }
            }
        }

        void onMessage(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *buf, muduo::Timestamp)
        {
            auto base_buf = BufferFactory::create(buf);
            while (true)
            {
                if (!_protocol->canProcessed(base_buf))
                {
                    if (base_buf->readableSize() > maxDataSize)
                    {
                        conn->shutdown();
                        ELOG("Server receive buffer exceeded limit!");
                        return;
                    }
                    break;
                }
                BaseMessage::ptr msg;
                if (!_protocol->onMessage(base_buf, msg))
                {
                    conn->shutdown();
                    ELOG("Server failed to decode frame!");
                    return;
                }
                BaseConnection::ptr base_conn;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(conn);
                    if (it == _conns.end())
                    {
                        conn->shutdown();
                        return;
                    }
                    base_conn = it->second;
                }
                if (_cb_message)
                {
                    _cb_message(base_conn, msg);
                }
            }
        }

    private:
        static constexpr size_t maxDataSize = (1u << 20); // 1 MB
        BaseProtocol::ptr _protocol;
        std::mutex _mutex;
        std::unordered_map<muduo::net::TcpConnectionPtr, BaseConnection::ptr> _conns;
        // Declared after _conns/_mutex so _server tears down before callbacks can access them.
        muduo::net::EventLoop _baseloop;
        muduo::net::TcpServer _server;
    };

    class MuduoServerFactory
    {
    public:
        template <typename... Args>
        static BaseServer::ptr create(Args &&...args)
        {
            return std::make_shared<MuduoServer>(std::forward<Args>(args)...);
        }
    };

    class MuduoClient : public BaseClient
    {
    public:
        using ptr = std::shared_ptr<MuduoClient>;

        MuduoClient(const std::string &sip, int sport, int connect_timeout_ms = 3000)
            : _protocol(ProtocolFactory::create()),
              _connect_timeout_ms(connect_timeout_ms),
              _connected_flag(false),
              _baseloop(_loopthread.startLoop()),
              _client(_baseloop, muduo::net::InetAddress(sip, sport), "MuduoClient") {}

        ~MuduoClient() override
        {
            _client.disconnect();
            _client.stop();
            std::unique_lock<std::mutex> lock(_mutex);
            _conn.reset();
        }

        void connect() override
        {
            DLOG("Connecting to server...");
            _client.setConnectionCallback(
                std::bind(&MuduoClient::onConnection, this, std::placeholders::_1));
            _client.setMessageCallback(
                std::bind(&MuduoClient::onMessage, this,
                          std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
            _client.connect();
            std::unique_lock<std::mutex> lock(_mutex);
            if (_connect_timeout_ms > 0)
            {
                bool ok = _conn_cv.wait_for(lock, std::chrono::milliseconds(_connect_timeout_ms),
                                            [this]() { return _connected_flag; });
                if (!ok)
                {
                    ELOG("Connect timed out after %d ms!", _connect_timeout_ms);
                    _client.stop();
                    return;
                }
            }
            else
            {
                _conn_cv.wait(lock, [this]() { return _connected_flag; });
            }
            DLOG("Connected to server.");
        }

        void shutdown() override
        {
            _client.disconnect();
        }

        bool send(const BaseMessage::ptr &msg) override
        {
            BaseConnection::ptr conn = connection();
            if (!conn || !conn->connected())
            {
                ELOG("Client send failed: connection is closed!");
                return false;
            }
            return conn->send(msg);
        }

        BaseConnection::ptr connection() override
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _conn;
        }

        bool connected() override
        {
            BaseConnection::ptr conn = connection();
            return (conn && conn->connected());
        }

    private:
        void onConnection(const muduo::net::TcpConnectionPtr &conn)
        {
            if (conn->connected())
            {
                DLOG("Client connection established: %s", conn->peerAddress().toIpPort().c_str());
                auto new_conn = ConnectionFactory::create(conn, _protocol);
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    _conn = new_conn;
                    _connected_flag = true;
                }
                _conn_cv.notify_all();
                if (_cb_connection)
                {
                    _cb_connection(new_conn);
                }
            }
            else
            {
                DLOG("Client connection closed: %s", conn->peerAddress().toIpPort().c_str());
                BaseConnection::ptr closed_conn;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    closed_conn = _conn;
                    _conn.reset();
                    _connected_flag = false;
                }
                if (_cb_close && closed_conn)
                {
                    _cb_close(closed_conn);
                }
            }
        }

        void onMessage(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *buf, muduo::Timestamp)
        {
            auto base_buf = BufferFactory::create(buf);
            while (true)
            {
                if (!_protocol->canProcessed(base_buf))
                {
                    if (base_buf->readableSize() > maxDataSize)
                    {
                        conn->shutdown();
                        ELOG("Client receive buffer exceeded limit!");
                        return;
                    }
                    break;
                }
                BaseMessage::ptr msg;
                if (!_protocol->onMessage(base_buf, msg))
                {
                    conn->shutdown();
                    ELOG("Client failed to decode frame!");
                    return;
                }
                BaseConnection::ptr base_conn = connection();
                if (_cb_message && base_conn)
                {
                    _cb_message(base_conn, msg);
                }
            }
        }

    private:
        static constexpr size_t maxDataSize = (1u << 20); // 1 MB
        BaseProtocol::ptr _protocol;
        int _connect_timeout_ms;
        std::mutex _mutex;
        std::condition_variable _conn_cv;
        bool _connected_flag;
        // Declared before _conn and _client so _loopthread outlives both.
        muduo::net::EventLoopThread _loopthread;
        muduo::net::EventLoop *_baseloop;
        BaseConnection::ptr _conn;
        muduo::net::TcpClient _client;
    };

    class MuduoClientFactory
    {
    public:
        template <typename... Args>
        static BaseClient::ptr create(Args &&...args)
        {
            return std::make_shared<MuduoClient>(std::forward<Args>(args)...);
        }
    };
} // namespace rpc
