package io.github.gcbond.openhc.platform.bluetooth

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothServerSocket
import android.bluetooth.BluetoothSocket
import android.os.SystemClock
import java.io.Closeable
import java.io.IOException
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue

/**
 * 经典蓝牙 RFCOMM 服务端：带服务记录（SDP 里登记 [uuid]；服务名 [serviceName] 随意，手机不看），只接受一条连接。
 * 无线连接的蓝牙控制通道、认证子通道各用一个。
 *
 * 默认用「不加密、不要求认证」的开法；有的车机只拒这一种，会依次退到「只加密」「加密+认证」，
 * 见 [RfcommListeners]。都开不了时报上去的说明里带着车机蓝牙的现状和探针结果，便于判断原因。
 *
 * 线程：[start] 之后一个线程依次「开监听 → 读通道号（[RfcommChannel]）→ onListening → accept → onAccepted → 读」，
 * 回调都在这个线程上按顺序发生；写在另一个线程上排队按顺序做，[write] 不阻塞。
 *
 * 关闭：关监听只撤掉服务记录、不再接受连接，已接受的连接不受影响；关连接先把排着的写发完（最多等 [FLUSH_LIMIT_MS]），
 * 刚写过就再稍等一下让数据发出去，然后关掉。本机关掉的监听和连接不再回调。
 *
 * 安卓 12 起开监听要先拿到「附近的设备」权限（BLUETOOTH_CONNECT），没有时报 onListenFailed。
 */
class RfcommServer(
    private val adapter: BluetoothAdapter,
    private val serviceName: String,
    private val uuid: UUID,
    private val events: RfcommEvents,
    private val threadName: String = "OpenHC-Rfcomm",
) : RfcommEndpoint {

    private val lock = Any()
    private var started = false
    private var server: BluetoothServerSocket? = null
    private var socket: BluetoothSocket? = null
    private var listenerClosed = false
    private var connectionClosed = false

    /** 待写的数据（ByteArray）和关闭标记 [CLOSE]，写线程按顺序处理。 */
    private val writes = LinkedBlockingQueue<Any>()

    @Volatile
    private var lastWriteAt = 0L

    override fun start() {
        synchronized(lock) {
            check(!started) { "start 只能调用一次" }
            started = true
        }
        daemon(threadName) { run() }
    }

    override fun write(bytes: ByteArray) {
        if (isConnectionClosed()) return
        writes.add(bytes)
    }

    override fun closeListener() {
        val s = synchronized(lock) {
            if (listenerClosed) return
            listenerClosed = true
            server
        }
        // 关掉就撤掉了服务记录；正卡在 accept 上的线程随之出错退出，不再上报。
        s?.let { closeQuietly(it) }
    }

    override fun closeConnection() {
        val client = synchronized(lock) {
            if (connectionClosed) return
            connectionClosed = true
            socket
        } ?: return // 还没接受连接：之后接受到的直接关掉。
        writes.add(CLOSE)
        // 对端不收、写被卡住时兜底：到时间直接关，卡住的写随之出错。
        daemon("$threadName-close") {
            sleepQuietly(FLUSH_LIMIT_MS)
            closeQuietly(client)
        }
    }

    // ---------------------------------------------------------------- 监听线程

    // 权限由调用方在开始前确认；没有时系统抛 SecurityException，下面按开监听失败上报。
    @SuppressLint("MissingPermission")
    private fun run() {
        // 兜底：这是后台线程，任何漏掉的异常都会把整个进程带走（界面上就是闪退）。
        // 真漏了也要先报成「开监听失败」，让界面有话说、诊断日志有记录。
        try {
            listenAndServe()
        } catch (e: Throwable) {
            android.util.Log.e(TAG, "开监听线程出了意外：${describe(e)}", e)
            if (e is InterruptedException) Thread.currentThread().interrupt()
            failListen("开监听失败：内部错误（${describe(e)}）")
        }
    }

    private fun listenAndServe() {
        // 开监听并 accept，accept 失败时重建监听重试。
        // 掌讯等安卓 4.2/4.4 定制机的 JSR82 蓝牙栈上，listen 开出来的句柄在 SDP 注册后常常立刻失效，
        // accept() 一调用就抛 IOException: Connection is not created (failed or aborted)，根本等不到手机。
        // 这种句柄重建一次往往能恢复（AOSP 系统应用自己开监听也是失败重试），所以这里重试若干次，
        // 而不是一失败就放弃整个会话。
        var lastError: String? = null
        for (attempt in 1..ACCEPT_RETRIES) {
            if (isListenerClosed()) return
            // 几种开法轮着试，每轮之间等一会儿，最多 10 轮（见 RfcommListeners：AOSP 自己也是这么试的）。
            val opened = RfcommListeners.openWithServiceRecord(adapter, serviceName, uuid, cancelled = ::isListenerClosed)
            val listener = opened.socket
            if (listener == null) {
                if (attempt == 1) {
                    // 第一次就开不起来：给归因，附上探针明细和车机蓝牙现状。
                    val probe = RfcommListeners.probeFixedChannels(adapter)
                    val reason = RfcommListeners.diagnose(adapter, probe.conclusion, probe.detail)
                    val env = RfcommListeners.environment(adapter)
                    android.util.Log.w(
                        TAG,
                        "开监听失败：试了 ${opened.rounds} 轮都没成（${opened.how}）；探针：${probe.detail}；车机蓝牙：$env",
                    )
                    return failListen("开监听失败：试了 ${opened.rounds} 轮共 3 种开法都没成。$reason")
                }
                // 重建时开不起来：记一笔，隔一会儿再试。
                lastError = "重建监听失败（${opened.how}）"
                sleepQuietly(ACCEPT_RETRY_INTERVAL_MS)
                continue
            }
            val keep = synchronized(lock) {
                if (!listenerClosed) server = listener
                !listenerClosed
            }
            if (!keep) return closeQuietly(listener)
            val channel = RfcommChannel.read(listener)
            if (!isListenerClosed()) events.onListening(channel)

            val client = try {
                listener.accept()
            } catch (e: IOException) {
                lastError = describe(e)
                closeQuietly(listener)
                synchronized(lock) { if (server === listener) server = null }
                if (isListenerClosed()) return
                android.util.Log.w(TAG, "第 $attempt/$ACCEPT_RETRIES 次 accept 失败：$lastError，重建监听重试")
                if (attempt < ACCEPT_RETRIES) {
                    sleepQuietly(ACCEPT_RETRY_INTERVAL_MS)
                    continue
                }
                // 重试到头还不行：报上去，并在说明里点明是这台车的蓝牙栈接不了连接。
                if (!isListenerClosed()) {
                    events.onListenFailed(
                        "等连接时出错（重建 $ACCEPT_RETRIES 次监听仍失败）：$lastError。" +
                            "这台车的蓝牙协议栈不接受连接，无线连不上，请改用数据线连接。",
                    )
                }
                return
            }
            val accepted = synchronized(lock) {
                if (!connectionClosed) socket = client
                !connectionClosed
            }
            if (!accepted) return closeQuietly(client)
            val address = try {
                client.remoteDevice?.address
            } catch (e: RuntimeException) {
                null
            } ?: ""
            daemon("$threadName-write") { writeLoop(client) }
            if (!isConnectionClosed()) events.onAccepted(address)
            readLoop(client)
            return
        }
    }

    private fun readLoop(client: BluetoothSocket) {
        val buffer = ByteArray(READ_BUFFER_BYTES)
        try {
            val input = client.inputStream
            while (true) {
                val n = input.read(buffer)
                if (n < 0) {
                    if (!isConnectionClosed()) events.onClosed()
                    return
                }
                if (n > 0 && !isConnectionClosed()) events.onData(buffer.copyOf(n))
            }
        } catch (e: IOException) {
            if (isConnectionClosed()) return
            // 对端关闭时安卓的蓝牙 socket 不返回 -1，而是抛出带「read return: -1」的异常。
            if (e.message?.contains(PEER_CLOSED_TEXT) == true) events.onClosed() else events.onConnectionError("读失败：${describe(e)}")
        }
    }

    // ---------------------------------------------------------------- 写线程

    private fun writeLoop(client: BluetoothSocket) {
        try {
            val output = client.outputStream
            while (true) {
                val item = writes.take()
                if (item === CLOSE) break
                output.write(item as ByteArray)
                output.flush()
                lastWriteAt = SystemClock.elapsedRealtime()
            }
            // 关闭前刚写过：稍等一下，免得最后一帧还在系统缓冲里就随连接一起被丢掉。
            val sinceWrite = SystemClock.elapsedRealtime() - lastWriteAt
            if (lastWriteAt != 0L && sinceWrite < LINGER_MS) sleepQuietly(LINGER_MS - sinceWrite)
        } catch (e: IOException) {
            if (!isConnectionClosed()) events.onConnectionError("写失败：${describe(e)}")
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
        }
        closeQuietly(client)
    }

    // ---------------------------------------------------------------- 工具

    private fun failListen(message: String) {
        if (!isListenerClosed()) events.onListenFailed(message)
    }

    private fun isListenerClosed() = synchronized(lock) { listenerClosed }

    private fun isConnectionClosed() = synchronized(lock) { connectionClosed }

    private companion object {
        /** 关闭标记。 */
        val CLOSE = Any()

        /** 关连接时等排着的写发完的上限。 */
        const val FLUSH_LIMIT_MS = 1_500L

        /** 刚写完就关时多等这么久。 */
        const val LINGER_MS = 200L

        /** accept 失败后重建监听重试的次数（对付 4.x 蓝牙栈句柄立刻失效）。 */
        const val ACCEPT_RETRIES = 8

        /** 两次重建之间等多久。 */
        const val ACCEPT_RETRY_INTERVAL_MS = 300L

        /** RFCOMM 一帧通常不到 1 KB，读缓冲给足。 */
        const val READ_BUFFER_BYTES = 4096

        const val PEER_CLOSED_TEXT = "read return: -1"

        const val TAG = "OpenHC-Rfcomm"

        fun daemon(name: String, body: () -> Unit) {
            val t = Thread(body, name)
            t.isDaemon = true
            t.start()
        }

        fun sleepQuietly(millis: Long) {
            try {
                Thread.sleep(millis)
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
            }
        }

        fun closeQuietly(closeable: Closeable) {
            try {
                closeable.close()
            } catch (e: IOException) {
                // 关闭时的错误没有意义。
            }
        }

        fun describe(e: Throwable): String = e.javaClass.simpleName + (e.message?.let { "：$it" } ?: "")
    }
}
