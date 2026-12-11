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

import jetbrains.exodus.bindings.StringBinding
import jetbrains.exodus.env.EnvironmentConfig
import jetbrains.exodus.env.EnvironmentTestsBase
import jetbrains.exodus.env.StoreConfig
import jetbrains.exodus.log.LogConfig
import org.junit.Assert
import org.junit.Test
import java.util.*

/**
 * Randomized GC test with cache page size smaller than file size, so that loggables can be padded
 * to the page boundary in the middle of a file. Files are cleaned in random order, and all stores
 * are verified against a reference model after reopening the environment.
 *
 * Reproduces loss of live data in Patricia trees with duplicates, caused by back references of
 * Patricia roots computed before page padding.
 */
class GarbageCollectorPagePaddingTest : EnvironmentTestsBase() {

    override fun createEnvironment() {
        env = newEnvironmentInstance(LogConfig.create(reader, writer), newConfig(useVersion1Format = true))
    }

    @Test
    fun patriciaWithDuplicatesSeed3() = run(seed = 3, onlyStore = 3, oneFile = true, verifyAll = true)

    @Test
    fun patriciaWithDuplicatesSeed9() = run(seed = 9, onlyStore = 3, oneFile = true, verifyAll = true)

    @Test
    fun allStoresSeed3() = run(seed = 3)

    @Test
    fun allStoresSeed9() = run(seed = 9)

    @Test
    fun allStoresSeed3Version2Format() {
        recreateEnvinronment(newConfig(useVersion1Format = false))
        run(seed = 3)
    }

    /**
     * @param seed      random seed
     * @param onlyStore index of the only store config to use, or -1 to use all of them
     * @param oneFile   clean one file at a time
     * @param verifyAll reopen and verify after each iteration
     */
    private fun run(
        seed: Long, onlyStore: Int = -1, oneFile: Boolean = false, verifyAll: Boolean = false, iterations: Int = 300
    ) {
        val rnd = Random(seed)
        val models = List(CONFIGS.size) { TreeMap<String, TreeSet<String>>() }
        val keySpace = 50 + rnd.nextInt(400)
        for (iteration in 0 until iterations) {
            val ops = 1 + rnd.nextInt(if (rnd.nextInt(10) == 0) 400 else 30)
            env.executeInTransaction { txn ->
                repeat(ops) {
                    val s = if (onlyStore >= 0) onlyStore else rnd.nextInt(CONFIGS.size)
                    val store = env.openStore("s$s", CONFIGS[s], txn)
                    val model = models[s]
                    val key = "k" + (if (rnd.nextInt(3) == 0) "" else "prefix") + rnd.nextInt(keySpace)
                    val dup = CONFIGS[s].duplicates
                    if (rnd.nextInt(10) < 7) {
                        val value = "v" + rnd.nextInt(if (dup) 60 else 1000) +
                                "x".repeat(rnd.nextInt(if (rnd.nextInt(20) == 0) 300 else 20))
                        store.put(txn, StringBinding.stringToEntry(key), StringBinding.stringToEntry(value))
                        if (dup) {
                            model.getOrPut(key) { TreeSet() }.add(value)
                        } else {
                            model[key] = TreeSet(listOf(value))
                        }
                    } else {
                        store.delete(txn, StringBinding.stringToEntry(key))
                        model.remove(key)
                    }
                }
            }
            if (rnd.nextInt(4) == 0) {
                val files = env.log.allFileAddresses.sortedArray()
                if (files.size > 3) {
                    val n = if (oneFile) 1 else 1 + rnd.nextInt(minOf(3, files.size - 3))
                    repeat(n) {
                        try {
                            env.gc.doCleanFile(files[rnd.nextInt(files.size - 3)])
                        } catch (_: Throwable) {
                            // e.g. the file is already cleaned
                        }
                    }
                    env.gc.testDeletePendingFiles()
                }
            }
            if (rnd.nextInt(10) == 0 || iteration == iterations - 1 || verifyAll) {
                reopenEnvironment()
                verify(models, "seed=$seed it=$iteration")
            }
        }
    }

    private fun verify(models: List<TreeMap<String, TreeSet<String>>>, context: String) {
        env.executeInReadonlyTransaction { txn ->
            for (s in CONFIGS.indices) {
                val model = models[s]
                if (!env.storeExists("s$s", txn)) {
                    Assert.assertTrue("$context store=$s is missing", model.isEmpty())
                    continue
                }
                val store = env.openStore("s$s", CONFIGS[s], txn)
                val actual = TreeMap<String, TreeSet<String>>()
                try {
                    store.openCursor(txn).use { cursor ->
                        while (cursor.next) {
                            actual.getOrPut(StringBinding.entryToString(cursor.key)) { TreeSet() }
                                .add(StringBinding.entryToString(cursor.value))
                        }
                    }
                } catch (t: Throwable) {
                    throw AssertionError("$context store=$s read failure", t)
                }
                Assert.assertEquals("$context store=$s", model, actual)
            }
        }
    }

    companion object {

        private val CONFIGS = arrayOf(
            StoreConfig.WITHOUT_DUPLICATES,
            StoreConfig.WITH_DUPLICATES,
            StoreConfig.WITHOUT_DUPLICATES_WITH_PREFIXING,
            StoreConfig.WITH_DUPLICATES_WITH_PREFIXING
        )

        // the format of Patricia nodes affects the log layout, and hence the scenarios the test produces
        private fun newConfig(useVersion1Format: Boolean) = EnvironmentConfig()
            .setUseVersion1Format(useVersion1Format)
            .setLogCacheShared(false)
            .setGcEnabled(false)
            .setLogFileSize(4)
            .setLogCachePageSize(1024)
    }
}
