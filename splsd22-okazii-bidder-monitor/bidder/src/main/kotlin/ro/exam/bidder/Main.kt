package ro.exam.bidder

import ro.exam.shared.Message
import ro.exam.shared.MonitorClient
import ro.exam.shared.MonitorEvent
import ro.exam.shared.MonitorEventType
import java.io.BufferedReader
import java.io.InputStreamReader
import java.net.Socket
import kotlin.random.Random

class BidderMicroservice(
    private val username: String,
    private val monitor: MonitorClient = MonitorClient(),
    private val auctioneerHost: String = "localhost",
    private val auctioneerPort: Int = 1500
) {
    fun run() {
        Socket(auctioneerHost, auctioneerPort).use { socket ->
            val identity = "${socket.localAddress.hostAddress}:${socket.localPort}"
            val bid = Random.nextInt(1_000, 10_001)
            val body = "licitez $bid $username"
            val message = Message.create(identity, body)
            socket.getOutputStream().write(message.serialize())
            socket.getOutputStream().flush()

            // notifica monitorul: bidder-ul a trimis o oferta
            monitor.send(MonitorEvent(MonitorEventType.BID_SENT, "bidder-$username", "$username liciteaza $bid RON"))

            println("[$username] oferta=$bid; astept rezultatul...")
            val result = Message.deserialize(BufferedReader(InputStreamReader(socket.getInputStream())).readLine())
            println("[$username] ${result.body}")
        }
    }
}

private fun parseName(args: Array<String>): String {
    val index = args.indexOf("--name")
    return if (index >= 0 && index + 1 < args.size) args[index + 1] else "utilizator-${Random.nextInt(1000, 9999)}"
}

fun main(args: Array<String>) = BidderMicroservice(parseName(args)).run()
