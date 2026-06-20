package ro.exam.shared

import java.net.Socket
import java.nio.charset.StandardCharsets
import java.time.Instant

enum class MonitorEventType {
    BID_SENT,           // bidder-ul a trimis o oferta catre auctioneer
    BID_FORWARDED,      // auctioneer a trimis oferta catre message-processor
    BID_PROCESSED,      // message-processor a trimis oferta catre bidding-processor
    RESULT_DECIDED,     // bidding-processor a decis castigatorul
    RESULT_DELIVERED    // auctioneer a livrat rezultatul catre bidderi
}

data class MonitorEvent(
    val type: MonitorEventType,
    val source: String,         // microserviciul care genereaza evenimentul
    val detail: String,         // detaliu (ex: "licitez 4500 Daria")
    val timestampEpochMillis: Long = Instant.now().toEpochMilli()
) {
    fun serialize(): ByteArray =
        "$timestampEpochMillis\t${type.name}\t${escape(source)}\t${escape(detail)}\n"
            .toByteArray(StandardCharsets.UTF_8)

    companion object {
        fun deserialize(line: String): MonitorEvent {
            val parts = line.trimEnd('\r', '\n').split('\t', limit = 4)
            require(parts.size == 4) { "MonitorEvent invalid" }
            return MonitorEvent(
                type = MonitorEventType.valueOf(parts[1]),
                source = unescape(parts[2]),
                detail = unescape(parts[3]),
                timestampEpochMillis = parts[0].toLong()
            )
        }

        private fun escape(v: String) = v.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n")
        private fun unescape(v: String): String {
            val out = StringBuilder(); var esc = false
            for (c in v) { if (esc) { out.append(when(c){'t'->'\t';'n'->'\n';'\\'-> '\\';else->c}); esc=false } else if (c=='\\') esc=true else out.append(c) }
            return out.toString()
        }
    }
}

class MonitorClient(
    private val host: String = "localhost",
    private val port: Int = 1800
) {
    fun send(event: MonitorEvent) {
        runCatching {
            Socket(host, port).use { socket ->
                socket.getOutputStream().write(event.serialize())
                socket.getOutputStream().flush()
            }
        }.onFailure {
            System.err.println("[MonitorClient] avertisment: ${it.message}")
        }
    }
}
