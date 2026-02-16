package com.example.autodiscoveryservertest.data.db

import androidx.room.TypeConverter
import com.example.autodiscoveryservertest.data.entity.SyncStatus

/**
 * Room type converters for enum ↔ String persistence.
 */
class Converters {

    @TypeConverter
    fun fromSyncStatus(status: SyncStatus): String = status.name

    @TypeConverter
    fun toSyncStatus(value: String): SyncStatus = SyncStatus.valueOf(value)
}
