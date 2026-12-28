#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "pulsenet/net/Server.h"
#include "rpc/common/logger.hpp"
#include "rpc/protocol/lv_codec.hpp"
#include "rpc/transport/transport.hpp"

namespace rpc
{
    class PulseNetBuffer : public BaseBuffer
    {
    public:
        using ptr = std::shared_ptr<PulseNetBuffer>;

        explicit PulseNetBuffer(pulsenet::Buffer *buf) : _buf(buf) {}

        size_t readableSize() override
        {
            return static_cast<size_t>(_buf->ReadableSize());
        }

        int32_t peekInt32() override
        {
            return _buf->PeekInt32();
        }

        void retrieveInt32() override
        {
            _buf->RetrieveInt32();
        }

        int32_t readInt32() override
        {
            return _buf->ReadInt32();
        }

        std::string retrieveAsString(size_t len) override
        {
            return _buf->ReadAsStringAndPop(static_cast<uint64_t>(len));
        }

    private:
        pulsenet::Buffer *_buf;
    };

    class PulseNetConnection : public BaseConnection
    {
    public:
        using ptr = std::shared_ptr<PulseNetConnection>;

        PulseNetConnection(const pulsenet::ConnectionPtr &conn, const BaseProtocol::ptr &protocol)
            : _protocol(protocol), _conn(conn) {}

        bool send(const BaseMessage::ptr &msg) override
        {
            if (!_conn || !_conn->Connected())
            {
                return false;
            }
            std::string body = _protocol->serialize(msg);
            if (body.empty())
            {
                return false;
            }
            _conn->Send(body);
            return true;
        }

        void shutdown() override
        {
            _conn->Shutdown();
        }

        bool connected() override
        {
            return _conn->Connected();
        }

    private:
        BaseProtocol::ptr _protocol;
        pulsenet::ConnectionPtr _conn;
    };

    class PulseNetServer : public BaseServer
    {
    public:
        using ptr = std::shared_ptr<PulseNetServer>;

        explicit PulseNetServer(int port, int io_threads = 0, const std::string &bind_ip = "")
            : _protocol(ProtocolFactory::create()),
              _server(port, resolveBindIp(bind_ip))
        {
            if (io_threads > 0)
            {
                _server.SetThreadCount(io_threads);
            }
            // Hard cap per-connection send buffer at 16MB to prevent slow-reader OOM
            _server.SetMaxSendBufferSize(16u * 1024u * 1024u);
        }

        void start() override
        {
            _server.SetConnectedCallback(
                std::bind(&PulseNetServer::onConnected, this, std::placeholders::_1));
            _server.SetMessageCallback(
                std::bind(&PulseNetServer::onMessage, this, std::placeholders::_1, std::placeholders::_2));
            _server.SetClosedCallback(
                std::bind(&PulseNetServer::onClosed, this, std::placeholders::_1));
            _server.Start();
        }

    private:
        static std::string resolveBindIp(const std::string &explicit_ip)
        {
            if (!explicit_ip.empty())
            {
                return explicit_ip;
            }
            const char *env_ip = std::getenv("PULSERPC_BIND_IP");
            if (env_ip && env_ip[0] != '\0')
            {
                return std::string(env_ip);
            }
            return "127.0.0.1";
        }

        void onConnected(const pulsenet::ConnectionPtr &conn)
        {
            conn->SetTcpNoDelay(true);
            DLOG("PulseNetServer connection established: id=%lu", static_cast<unsigned long>(conn->Id()));
            auto rpc_conn = std::make_shared<PulseNetConnection>(conn, _protocol);
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _conns[conn->Id()] = rpc_conn;
            }
            if (_cb_connection)
            {
                _cb_connection(rpc_conn);
            }
        }

        void onClosed(const pulsenet::ConnectionPtr &conn)
        {
            DLOG("PulseNetServer connection closed: id=%lu", static_cast<unsigned long>(conn->Id()));
            BaseConnection::ptr rpc_conn;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                auto it = _conns.find(conn->Id());
                if (it == _conns.end())
                {
                    return;
                }
                rpc_conn = it->second;
                _conns.erase(it);
            }
            if (_cb_close)
            {
                _cb_close(rpc_conn);
            }
        }

        void onMessage(const pulsenet::ConnectionPtr &conn, pulsenet::Buffer *buf)
        {
            auto base_buf = std::make_shared<PulseNetBuffer>(buf);
            while (true)
            {
                if (!_protocol->canProcessed(base_buf))
                {
                    if (base_buf->readableSize() > maxDataSize)
                    {
                        conn->Shutdown();
                        ELOG("PulseNetServer receive buffer exceeded limit!");
                        return;
                    }
                    break;
                }
                BaseMessage::ptr msg;
                if (!_protocol->onMessage(base_buf, msg))
                {
                    conn->Shutdown();
                    ELOG("PulseNetServer failed to decode frame!");
                    return;
                }
                BaseConnection::ptr base_conn;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(conn->Id());
                    if (it == _conns.end())
                    {
                        conn->Shutdown();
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
        std::unordered_map<uint64_t, BaseConnection::ptr> _conns;
        // Declared last so _server stops I/O threads before _conns and _mutex are destroyed.
        pulsenet::TcpServer _server;
    };

    class PulseNetServerFactory
    {
    public:
        template <typename... Args>
        static BaseServer::ptr create(Args &&...args)
        {
            return std::make_shared<PulseNetServer>(std::forward<Args>(args)...);
        }
    };

    class PulseNetClient : public BaseClient
    {
    public:
        using ptr = std::shared_ptr<PulseNetClient>;

        PulseNetClient(const std::string &sip, int sport, int connect_timeout_ms = 3000)
            : _protocol(ProtocolFactory::create()),
              _connect_timeout_ms(connect_timeout_ms),
              _connected_flag(false),
              _conn_id(0),
              _baseloop(_loopthread.GetLoop()),
              _client(_baseloop, sip, static_cast<uint16_t>(sport)) {}

        ~PulseNetClient() override
        {
            _client.Stop();
            std::unique_lock<std::mutex> lock(_mutex);
            _conn.reset();
        }

        void connect() override
        {
            DLOG("PulseNetClient connecting to server...");
            _client.SetConnectedCallback(
                std::bind(&PulseNetClient::onConnected, this, std::placeholders::_1));
            _client.SetMessageCallback(
                std::bind(&PulseNetClient::onMessage, this, std::placeholders::_1, std::placeholders::_2));
            _client.SetClosedCallback(
                std::bind(&PulseNetClient::onClosed, this, std::placeholders::_1));
            _client.Connect();

            std::unique_lock<std::mutex> lock(_mutex);
            if (_connect_timeout_ms > 0)
            {
                bool ok = _conn_cv.wait_for(lock, std::chrono::milliseconds(_connect_timeout_ms),
                                            [this]() { return _connected_flag; });
                if (!ok)
                {
                    ELOG("PulseNetClient connect timed out after %d ms!", _connect_timeout_ms);
                    lock.unlock();
                    _client.Stop();
                    return;
                }
            }
            else
            {
                _conn_cv.wait(lock, [this]() { return _connected_flag; });
            }
            DLOG("PulseNetClient connected to server.");
        }

        void shutdown() override
        {
            _client.Disconnect();
        }

        bool send(const BaseMessage::ptr &msg) override
        {
            BaseConnection::ptr conn = connection();
            if (!conn || !conn->connected())
            {
                ELOG("PulseNetClient send failed: connection is closed!");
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
        void onConnected(const pulsenet::ConnectionPtr &conn)
        {
            conn->SetTcpNoDelay(true);
            DLOG("PulseNetClient connection established: id=%lu", static_cast<unsigned long>(conn->Id()));
            auto new_conn = std::make_shared<PulseNetConnection>(conn, _protocol);
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _conn = new_conn;
                _conn_id = conn->Id();
                _connected_flag = true;
            }
            _conn_cv.notify_all();
            if (_cb_connection)
            {
                _cb_connection(new_conn);
            }
        }

        void onClosed(const pulsenet::ConnectionPtr &conn)
        {
            DLOG("PulseNetClient connection closed: id=%lu", static_cast<unsigned long>(conn->Id()));
            BaseConnection::ptr closed_conn;
            {
                std::unique_lock<std::mutex> lock(_mutex);
                if (!_conn || _conn_id != conn->Id())
                {
                    return;
                }
                closed_conn = _conn;
                _conn.reset();
                _conn_id = 0;
                _connected_flag = false;
            }
            if (_cb_close && closed_conn)
            {
                _cb_close(closed_conn);
            }
        }

        void onMessage(const pulsenet::ConnectionPtr &conn, pulsenet::Buffer *buf)
        {
            auto base_buf = std::make_shared<PulseNetBuffer>(buf);
            while (true)
            {
                if (!_protocol->canProcessed(base_buf))
                {
                    if (base_buf->readableSize() > maxDataSize)
                    {
                        conn->Shutdown();
                        ELOG("PulseNetClient receive buffer exceeded limit!");
                        return;
                    }
                    break;
                }
                BaseMessage::ptr msg;
                if (!_protocol->onMessage(base_buf, msg))
                {
                    conn->Shutdown();
                    ELOG("PulseNetClient failed to decode frame!");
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
        uint64_t _conn_id;
        BaseConnection::ptr _conn;
        // Declared before _client so _client destroys while _loopthread is still alive.
        pulsenet::LoopThread _loopthread;
        pulsenet::EventLoop *_baseloop;
        pulsenet::TcpClient _client;
    };

    class PulseNetClientFactory
    {
    public:
        template <typename... Args>
        static BaseClient::ptr create(Args &&...args)
        {
            return std::make_shared<PulseNetClient>(std::forward<Args>(args)...);
        }
    };
} // namespace rpc
