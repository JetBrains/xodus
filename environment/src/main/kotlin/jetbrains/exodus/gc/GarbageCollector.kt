/*
 * Copyright ${inceptionYear} - ${year} ${owner}
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package jetbrains.exodus.gc

import jetbrains.exodus.ExodusException
import jetbrains.exodus.core.dataStructures.LongArrayList
import jetbrains.exodus.core.dataStructures.Priority
import jetbrains.exodus.core.dataStructures.hash.IntHashMap
import jetbrains.exodus.core.dataStructures.hash.PackedLongHashSet
import jetbrains.exodus.core.execution.Job
import jetbrains.exodus.core.execution.JobProcessorAdapter
import jetbrains.exodus.core.execution.LatchJob
import jetbrains.exodus.core.execution.SharedTimer
import jetbrains.exodus.env.*
import jetbrains.exodus.io.Block
import jetbrains.exodus.io.RemoveBlockType
import jetbrains.exodus.log.*
import jetbrains.exodus.runtime.OOMGuard
import jetbrains.exodus.tree.ExpiredLoggableCollection
import jetbrains.exodus.tree.patricia.UnexpectedLoggableException
import jetbrains.exodus.util.DeferredIO
import mu.KLogging
import java.io.File
import java.io.PrintWriter
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardOpenOption
import java.util.*
import java.util.concurrent.ConcurrentLinkedQueue


class GarbageCollector(internal val environment: EnvironmentImpl) {

    // the last time when background cleaning job was invoked
    var lastInvocationTime = 0L
    private val ec: EnvironmentConfig = environment.environmentConfig
    val utilizationProfile = UtilizationProfile(environment, this)
    private val pendingFilesToDelete = PackedLongHashSet()
    private val deletionQueue = ConcurrentLinkedQueue<Long>()
    internal val cleaner = BackgroundCleaner(this)
    private val openStoresCache = IntHashMap<StoreImpl>()

    private var lastBrokenMessage = 0L
    private var errorsSinceStart = 0L

    init {
        environment.log.addBlockListener(object : AbstractBlockListener() {

            override fun blockCreated(block: Block) {
                utilizationProfile.estimateTotalBytes()
                if (!cleaner.isCleaning && isTooMuchFreeSpace) {
                    wake()
                }
            }
        })
        SharedTimer.registerPeriodicTask(PeriodicGc(this))
    }

    internal val maximumFreeSpacePercent: Int
        get() = 100 - ec.gcMinUtilization

    internal val isTooMuchFreeSpace: Boolean
        get() = utilizationProfile.totalFreeSpacePercent() > maximumFreeSpacePercent

    internal val minFileAge: Int
        get() = ec.gcFileMinAge

    internal val log: Log
        get() = environment.log

    internal val startTime: Long
        get() = environment.created + ec.gcStartIn

    val isSuspended: Boolean
        get() = cleaner.isSuspended

    fun clear() {
        utilizationProfile.clear()
        pendingFilesToDelete.clear()
        deletionQueue.clear()
        openStoresCache.clear()
    }

    fun getCleanerJobProcessor() = cleaner.getJobProcessor()

    @Suppress("unused")
    fun setCleanerJobProcessor(processor: JobProcessorAdapter) {
        getCleanerJobProcessor().queue(object : Job() {
            override fun execute() {
                cleaner.setJobProcessor(processor)
                wake(true)
            }
        }, Priority.highest)
    }

    fun addBeforeGcAction(action: Runnable) = cleaner.addBeforeGcAction(action)

    fun wake(estimateTotalUtilization: Boolean = false) {
        if (ec.isGcEnabled) {
            environment.executeTransactionSafeTask {
                if (estimateTotalUtilization) {
                    utilizationProfile.estimateTotalBytes()
                }
                cleaner.queueCleaningJob()
            }
        }
    }

    internal fun wakeAt(millis: Long) {
        if (ec.isGcEnabled) {
            cleaner.queueCleaningJobAt(millis)
        }
    }

    fun fetchExpiredLoggables(loggables: ExpiredLoggableCollection) {
        utilizationProfile.fetchExpiredLoggables(loggables)
    }

    fun getFileFreeBytes(fileAddress: Long) = utilizationProfile.getFileFreeBytes(fileAddress)

    fun suspend() = cleaner.suspend()

    fun resume() = cleaner.resume()

    fun finish() = cleaner.finish()

    /* public access is necessary to invoke the method from the Reflect class */
    fun doCleanFile(fileAddress: Long) = doCleanFiles(setOf(fileAddress).iterator())

    /**
     * Cleans fragmented files. It is expected that the files are sorted by utilization, i.e.
     * the first files are more fragmented. In order to avoid race conditions and synchronization issues,
     * this method should be called from the thread of background cleaner.
     *
     * @param fragmentedFiles fragmented files
     * @return `false` if there was unsuccessful attempt to clean a file (GC txn wasn't acquired or flushed)
     */
    internal fun cleanFiles(fragmentedFiles: Iterator<Long>): Boolean {
        cleaner.checkThread()
        return doCleanFiles(fragmentedFiles)
    }

    internal fun isFileCleaned(file: Long) = pendingFilesToDelete.contains(file)

    internal val isStopGcFilePresent: Boolean
        get() = Files.exists(Paths.get(environment.location).resolve(STOP_GC_FILE))

    /**
     * Creates the [STOP_GC_FILE] marker which disables file cleaning until the database is compacted.
     * The [reason] and the stack trace of the [cause] are written into the file. If the file already exists,
     * it is left intact, so it describes the first failure.
     */
    internal fun createStopGcFile(reason: String, cause: Throwable) {
        try {
            Files.newBufferedWriter(
                Paths.get(environment.location).resolve(STOP_GC_FILE),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE
            ).use { writer ->
                writer.write("${Date()}: $reason\n")
                PrintWriter(writer).let { printWriter ->
                    cause.printStackTrace(printWriter)
                    printWriter.flush()
                }
            }
        } catch (_: FileAlreadyExistsException) {
            // GC is already disabled
        } catch (e: Throwable) {
            loggingError(e) {
                "Error creating stop file: ${e.message}\n"
            }
        }
    }

    /**
     * For tests only!!!
     */
    fun waitForPendingGC() {
        getCleanerJobProcessor().waitForLatchJob(object : LatchJob() {
            override fun execute() {
                release()
            }
        }, 100, Priority.lowest)
    }

    /**
     * For tests only!!!
     */
    fun cleanEntireLog() {
        cleaner.cleanEntireLog()
    }

    /**
     * For tests only!!!
     */
    fun testDeletePendingFiles() {
        val files = pendingFilesToDelete.toLongArray()
        var aFileWasDeleted = false
        val currentFile = LongArray(1)
        for (file in files) {
            utilizationProfile.removeFile(file)
            currentFile[0] = file
            environment.removeFiles(
                currentFile,
                if (ec.gcRenameFiles) RemoveBlockType.Rename else RemoveBlockType.Delete
            )
            aFileWasDeleted = true
        }
        if (aFileWasDeleted) {
            pendingFilesToDelete.clear()
            utilizationProfile.estimateTotalBytes()
        }
    }

    internal fun deletePendingFiles() {
        if (!cleaner.isCurrentThread) {
            getCleanerJobProcessor().queue(GcJob(this) {
                cleaner.deletePendingFiles()
            })
        } else {
            cleaner.deletePendingFiles()
        }
    }

    fun doDeletePendingFiles() {
        val filesToDelete = LongArrayList()
        while (true) {
            (deletionQueue.poll() ?: break).apply {
                if (pendingFilesToDelete.remove(this)) {
                    filesToDelete.add(this)
                }
            }
        }

        if (!filesToDelete.isEmpty) {
            // force flush and fsync in order to fix XD-249
            // in order to avoid data loss, it's necessary to make sure that any GC transaction is flushed
            // to underlying storage device before any file is deleted
            environment.flushAndSync()
            val filesArray = filesToDelete.toArray()
            environment.removeFiles(
                filesArray,
                if (ec.gcRenameFiles) RemoveBlockType.Rename else RemoveBlockType.Delete
            )
            filesArray.forEach { utilizationProfile.removeFile(it) }
            utilizationProfile.estimateTotalBytesAndWakeGcIfNecessary()
        }
    }

    private fun doCleanFiles(fragmentedFiles: Iterator<Long>): Boolean {
        if (isStopGcFilePresent) {
            val ts = System.currentTimeMillis()

            val printBrokenMessage = lastBrokenMessage + 15 * 60 * 1000 < ts
            if (printBrokenMessage) {
                lastBrokenMessage = ts

                logger.error {
                    "GC is disabled on database ${log.location} because of an GC error. " +
                            "Please file the issue to resolve the problem."
                }
            }

            return false
        }

        // if there are no more files then even don't start a txn
        if (!fragmentedFiles.hasNext()) {
            return true
        }


        val guard = OOMGuard(softRef = false)

        val sortedFiles = TreeSet<Long>()
        for (fileId in fragmentedFiles) {
            sortedFiles.add(fileId)
        }

        val sortedFilesIterator = sortedFiles.iterator()
        val txn: ReadWriteTransaction = try {
            environment.beginGCTransaction()
        } catch (_: ReadonlyTransactionException) {
            return false
        } catch (_: TransactionAcquireTimeoutException) {
            return false
        }

        val cleanedFiles = PackedLongHashSet()
        val isTxnExclusive = txn.isExclusive
        try {
            val started = System.currentTimeMillis()
            errorsSinceStart = 0

            while (sortedFilesIterator.hasNext()) {
                val file = sortedFilesIterator.next()

                DataCorruptionException.executeUnsafe {
                    cleanSingleFile(file, txn, started)
                }

                cleanedFiles.add(file)

                if (!isTxnExclusive) {
                    break // do not process more than one file in a non-exclusive txn
                }

                if (started + ec.gcTransactionTimeout <= System.currentTimeMillis()) {
                    val logCancelation = environment.environmentConfig.logGcCancelations
                    if (logCancelation) {
                        logger.warn(
                            "GC for database ${environment.log.location}" +
                                    " was interrupted because of timeout (${
                                        ec.gcTransactionTimeout
                                    } ms) while cleaning file ${LogUtil.getLogFilename(file)}"
                        )
                    }
                    break // break by timeout
                }

                if (guard.isItCloseToOOM()) {
                    val logCancelation = environment.environmentConfig.logGcCancelations
                    if (logCancelation) {
                        logger.warn(
                            "GC for database ${environment.log.location}" +
                                    " was interrupted because of risk of OutOfMemoryError while cleaning file ${
                                        LogUtil.getLogFilename(
                                            file
                                        )
                                    }"
                        )

                    }
                    break // break because of the risk of OutOfMemoryError
                }
            }
            if (!txn.forceFlush()) {
                // paranoiac check
                if (isTxnExclusive) {
                    throw ExodusException("Can't be: exclusive txn should be successfully flushed")
                }
                return false
            }
        } catch (_: ReadonlyTransactionException) {
            return false
        } catch (e: Throwable) {
            loggingError(e) {
                "Error during cleaning files: ${e.message}\n"
            }

            createStopGcFile("Error during cleaning files", e)

            throw ExodusException.toExodusException(e)
        } finally {
            txn.abort()
        }

        if (cleanedFiles.isNotEmpty()) {
            for (file in cleanedFiles) {
                if (isTxnExclusive) {
                    log.clearFileFromLogCache(file)
                }
                pendingFilesToDelete.add(file)
                utilizationProfile.resetFile(file)
            }
            utilizationProfile.estimateTotalBytes()
            environment.executeTransactionSafeTask {
                val filesDeletionDelay = ec.gcFilesDeletionDelay
                if (filesDeletionDelay == 0) {
                    queueDeletionOfFiles(cleanedFiles)
                } else {
                    DeferredIO.getJobProcessor().queueIn(object : Job() {
                        override fun execute() {
                            queueDeletionOfFiles(cleanedFiles)
                        }
                    }, filesDeletionDelay.toLong())
                }
            }
        }
        return true
    }

    private fun queueDeletionOfFiles(cleanedFiles: PackedLongHashSet) {
        for (file in cleanedFiles) {
            deletionQueue.offer(file)
        }
        deletePendingFiles()
    }

    /**
     * @param fileAddress address of the file to clean
     * @param txn         transaction
     */
    private fun cleanSingleFile(fileAddress: Long, txn: ReadWriteTransaction, startTs: Long) {
        // the file can be already cleaned
        if (isFileCleaned(fileAddress)) {
            throw ExodusException("Attempt to clean already cleaned file")
        }
        loggingInfo {
            "start cleanFile(${environment.location}${File.separatorChar}${
                LogUtil.getLogFilename(
                    fileAddress
                )
            })" +
                    ", free bytes = ${formatBytes(getFileFreeBytes(fileAddress))}"
        }
        val log = log
        if (logger.isDebugEnabled) {
            val high = log.highReadAddress
            val highFile = log.highFileAddress
            logger.debug(
                String.format(
                    "Cleaner acquired txn when log high address was: %d (%s@%d) when cleaning file %s",
                    high,
                    LogUtil.getLogFilename(highFile),
                    high - highFile,
                    LogUtil.getLogFilename(fileAddress)
                )
            )
        }

        val useTreeScan = ec.gcByTreeScan
        try {
            val nextFileAddress = fileAddress + log.fileLengthBound
            var loggables = log.getLoggableIterator(fileAddress)
            while (loggables.hasNext()) {
                val loggable = loggables.next()

                if (loggable == null || loggable.address >= nextFileAddress) {
                    break
                }

                val structureId = loggable.structureId
                if (structureId != Loggable.NO_STRUCTURE_ID && structureId != EnvironmentImpl.META_TREE_ID) {
                    var store = openStoresCache.get(structureId)
                    if (store == null) {
                        store = txn.openStoreByStructureId(structureId)
                        openStoresCache[structureId] = store
                    }

                    try {
                        if (useTreeScan) {
                            store.reclaimByTreeIteration(txn, fileAddress, nextFileAddress)
                        } else {
                            store.reclaim(txn, loggable, loggables)
                        }
                    } catch (e: ExodusException) {
                        errorsSinceStart++
                        val seconds = ((System.currentTimeMillis() - startTs) / 1000).coerceAtLeast(1)
                        val errorsRate = errorsSinceStart / seconds

                        if (errorsSinceStart > 10 && errorsRate > 1) {
                            throw e
                        }

                        logger.warn(
                            "Error during reclaiming loggable, trying to retry by iteration over the whole tree. Store: ${
                                store.name
                            }, loggable: ${
                                loggable.address
                            }, file name : ${
                                LogUtil.getLogFilename(
                                    fileAddress
                                )
                            }",
                            e
                        )

                        store.reclaimByTreeIteration(txn, fileAddress, nextFileAddress)

                        if (e is UnexpectedLoggableException) {
                            val loggableAddress = e.loggableAddress

                            if (loggableAddress > -1) {
                                loggables = log.getLoggableIterator(loggableAddress)
                            }
                        }
                    }

                }
            }
        } catch (e: Throwable) {
            logger.error("cleanFile(" + LogUtil.getLogFilename(fileAddress) + ')'.toString(), e)
            throw e
        }
    }

    companion object : KLogging() {

        const val UTILIZATION_PROFILE_STORE_NAME = "exodus.gc.up"
        const val STOP_GC_FILE = "stop.gc"

        @JvmStatic
        fun isUtilizationProfile(storeName: String): Boolean {
            return UTILIZATION_PROFILE_STORE_NAME == storeName
        }

        internal fun loggingInfo(message: () -> String) {
            logger.info { message() }
        }

        internal fun loggingError(t: Throwable?, message: () -> String) {
            if (t == null) {
                logger.error { message() }
            } else {
                logger.error(t) { message() }
            }
        }

        internal fun loggingDebug(message: () -> String) {
            logger.debug { message() }
        }

        internal fun formatBytes(bytes: Long) =
            if (bytes == Long.MAX_VALUE) "Unknown" else "${bytes / 1000}Kb"
    }
}