package ro.exam.monitor

import ro.exam.shared.MonitorEvent
import ro.exam.shared.MonitorEventType
import java.io.BufferedReader
import java.io.InputStreamReader
import java.net.ServerSocket
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter

// ─── interfata de stocare (principiul I din SOLID) ───────────────────────────

interface IBidderOperationStorage {
    fun save(entry: BidderOperationEntry)
}

// ─── POJO ────────────────────────────────────────────────────────────────────

data class BidderOperationEntry(
    val timestampEpochMillis: Long,
    val source: String,
    val detail: String
)

// ─── implementare concreta: fisier CSV ───────────────────────────────────────

class CsvBidderOperationStorage(
    private val path: Path = Path.of(System.getenv("BIDDER_OPS_FILE") ?: "data/bidder-operations.csv")
) : IBidderOperationStorage {

    private val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
        .withZone(ZoneId.systemDefault())
    private val lock = Any()

    override fun save(entry: BidderOperationEntry) {
        synchronized(lock) {
            path.parent?.let(Files::createDirectories)
            if (Files.notExists(path)) {
                Files.writeString(
                    path,
                    "timestamp,source,detail\n",
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND
                )
            }
            val ts = formatter.format(Instant.ofEpochMilli(entry.timestampEpochMillis))
            val line = "${ts},${escape(entry.source)},${escape(entry.detail)}\n"
            Files.writeString(path, line, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND)
            println("[BidderMonitor] salvat: $line".trimEnd())
        }
    }

    private fun escape(v: String) = if (v.contains(',') || v.contains('"')) "\"${v.replace("\"", "\"\"")}\"" else v
}

// ─── serviciu de filtrare (principiul S din SOLID) ───────────────────────────

class BidderMonitorService(private val storage: IBidderOperationStorage) {

    fun accept(event: MonitorEvent) {
        println("[BidderMonitor] eveniment primit: ${event.type} | ${event.source} | ${event.detail}")
        // filtram: pastram NUMAI operatiile bidder-ilor
        if (event.type == MonitorEventType.BID_SENT) {
            val entry = BidderOperationEntry(
                timestampEpochMillis = event.timestampEpochMillis,
                source = event.source,
                detail = event.detail
            )
            storage.save(entry)
        } else {
            println("[BidderMonitor] ignorat (nu este operatie bidder): ${event.type}")
        }
    }
}

// ─── microserviciul propriu-zis ───────────────────────────────────────────────

class BidderMonitorProcessorMicroservice(
    private val port: Int = 1800,
    private val service: BidderMonitorService = BidderMonitorService(CsvBidderOperationStorage())
) {
    fun run() {
        ServerSocket(port).use { server ->
            println("[BidderMonitorProcessor] asculta pe portul $port")
            println("[BidderMonitorProcessor] monitorizeaza TOATE evenimentele, salveaza NUMAI operatiile bidder-ilor")
            while (true) {
                val socket = server.accept()
                Thread {
                    socket.use {
                        runCatching {
                            val line = BufferedReader(InputStreamReader(it.getInputStream())).readLine()
                            if (line != null) service.accept(MonitorEvent.deserialize(line))
                        }.onFailure { e ->
                            println("[BidderMonitorProcessor] eroare la procesare: ${e.message}")
                        }
                    }
                }.start()
            }
        }
    }
}

fun main() = BidderMonitorProcessorMicroservice().run()
