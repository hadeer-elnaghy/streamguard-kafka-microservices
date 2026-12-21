<?php

namespace StreamGuard\Kafka;

final class KafkaConfig
{
    public static function brokers(): string
    {
        return (string) env('KAFKA_BROKERS', 'kafka:29092');
    }

    public static function transactionsTopic(): string
    {
        return (string) env('KAFKA_TOPIC_TRANSACTIONS', 'transactions.raw');
    }

    public static function approvedTopic(): string
    {
        return (string) env('KAFKA_TOPIC_APPROVED', 'transactions.approved');
    }

    public static function fraudAlertsTopic(): string
    {
        return (string) env('KAFKA_TOPIC_ALERTS', 'fraud.alerts');
    }

    public static function dltTopic(): string
    {
        return (string) env('KAFKA_TOPIC_DLT', 'transactions.dlt');
    }
}
