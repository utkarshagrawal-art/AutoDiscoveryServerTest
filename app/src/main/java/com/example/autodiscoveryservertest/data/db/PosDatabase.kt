package com.example.autodiscoveryservertest.data.db

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase
import androidx.room.TypeConverters
import com.example.autodiscoveryservertest.data.dao.InboxDao
import com.example.autodiscoveryservertest.data.dao.OutboxDao
import com.example.autodiscoveryservertest.data.entity.InboxMessage
import com.example.autodiscoveryservertest.data.entity.OutboxMessage

@Database(
    entities = [OutboxMessage::class, InboxMessage::class],
    version = 1,
    exportSchema = false
)
@TypeConverters(Converters::class)
abstract class PosDatabase : RoomDatabase() {

    abstract fun outboxDao(): OutboxDao
    abstract fun inboxDao(): InboxDao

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
