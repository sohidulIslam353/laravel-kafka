<?php

namespace App\Services;

use longlang\phpkafka\Producer\Producer;
use longlang\phpkafka\Producer\ProducerConfig;
use longlang\phpkafka\Consumer\Consumer;
use longlang\phpkafka\Consumer\ConsumerConfig;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Mail;
use App\Mail\WelcomeEmail;

class KafkaService
{
    protected Producer $producer;

    public function __construct()
    {
        // Producer configuration
        $config = new ProducerConfig();
        $config->setBootstrapServers(config('kafka.brokers'));
        $config->setAcks(0); // no ack
        $config->setClientId('laravel-kafka-client');

        $this->producer = new Producer($config);
    }

    /**
     * Kafka তে message পাঠানো
     */
    public function send(string $topic, string $value, string $key = ''): void
    {
        try {
            $this->producer->send($topic, $value, $key);
            Log::info("Message sent to topic: {$topic}");
        } catch (\Throwable $e) {
            Log::error("Kafka send error: " . $e->getMessage());
        }
    }

    /**
     * Kafka থেকে message consume করা
     * Example: auto send welcome email
     */
    public function consume(string $topic, callable $callback): void
    {
        try {
            $config = new ConsumerConfig();
            $config->setBootstrapServers(config('kafka.brokers'));
            $config->setGroupId(config('kafka.group_id'));
            $config->setTopic($topic);
            $config->setClientId('laravel-kafka-consumer');
            // $config->setAutoCommit(false);  // commit default false

            $consumer = new Consumer($config, $callback); // ✅ callback pass here
            $consumer->start(); // starts consuming
        } catch (\Throwable $e) {
            Log::error("Kafka consume error: " . $e->getMessage());
        }
    }
}
