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
        @Volatile
        private var INSTANCE: PosDatabase? = null

        fun getInstance(context: Context): PosDatabase {
            return INSTANCE ?: synchronized(this) {
                INSTANCE ?: Room.databaseBuilder(
                    context.applicationContext,
                    PosDatabase::class.java,
                    "pos_sync_database"
                )
                    .fallbackToDestructiveMigration()
                    .build()
                    .also { INSTANCE = it }
            }
        }
    }
}
