package com.example.autodiscoveryservertest.data.db

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase
import com.example.autodiscoveryservertest.data.dao.RelayDao
import com.example.autodiscoveryservertest.data.entity.RelayMessage

@Database(
    entities = [RelayMessage::class],
    version = 2,
    exportSchema = false
)
abstract class PosDatabase : RoomDatabase() {

    abstract fun relayDao(): RelayDao

    companion object {
        private const val DB_NAME = "pos_sync_database"

        @Volatile
        private var INSTANCE: PosDatabase? = null

        fun getInstance(context: Context): PosDatabase {
            return INSTANCE ?: synchronized(this) {
                INSTANCE ?: Room.databaseBuilder(
                    context.applicationContext,
                    PosDatabase::class.java,
                    DB_NAME
                )
                    .fallbackToDestructiveMigration()
                    .build()
                    .also { INSTANCE = it }
            }
        }

        /** Wipes DB and resets singleton, equivalent to fresh install DB state. */
        fun reset(context: Context) {
            synchronized(this) {
                try {
                    INSTANCE?.close()
                } catch (_: Exception) { }
                INSTANCE = null
                context.applicationContext.deleteDatabase(DB_NAME)
            }
        }
    }
}
