<?php

namespace App\Console\Commands;

use App\Mail\WelcomeEmail;
use App\Services\KafkaService;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Mail;

class KafkaConsumeUserCreate extends Command
{
    /**
     * The name and signature of the console command.
     *
     * @var string
     */
    protected $signature = 'kafka:consume:user-create';

    /**
     * The console command description.
     *
     * @var string
     */
    protected $description = 'Consume messages from user-create topic and send welcome emails';

    protected $kafka;

    public function __construct(KafkaService $kafka)
    {
        parent::__construct();
        $this->kafka = $kafka;
    }

    /**
     * Execute the console command.
     */
    public function handle()
    {

        $topic = 'user-create';

        $this->info("Kafka consumer started for topic: {$topic}");

        // call back function
        $this->kafka->consume($topic, function ($message) {

            // // Avro binary data
            // $stream = fopen('php://memory', 'w+');
            // fwrite($stream, $message->getValue());
            // rewind($stream);

            // // Deserialize using Avro
            // $reader = new AvroDataIOReader($stream, new AvroIODatumReader());
            // $data = iterator_to_array($reader); // Avro data array
            // $user = $data[0]; // Only one record

            // if (isset($user['email'])) {
            //     Mail::to($user['email'])->send(new WelcomeEmail($user));
            //     Log::info("Welcome email sent to: " . $user['email']);
            // }

            // Normal json
            try {
                $data = json_decode($message->getValue(), true);

                if (isset($data['email'])) {
                    Mail::to($data['email'])->send(new WelcomeEmail($data));
                    Log::info("Welcome email sent to: " . $data['email']);
                }

                // Ack after successful processing
                // $this->kafka->ack($message); //custom commit 
            } catch (\Exception $e) {
                Log::error("Failed to process message: " . $e->getMessage());
                // Optional: Push to dead-letter topic for failed messages
            }


            // retry logic if you want
            // $maxRetries = 3; // maximum retry attempts
            // $attempt = 0;

            // while ($attempt < $maxRetries) {
            //     try {
            //         $data = json_decode($message->getValue(), true);

            //         if (isset($data['email'])) {
            //             Mail::to($data['email'])->send(new WelcomeEmail($data));
            //             Log::info("Welcome email sent to: " . $data['email']);
            //         }

            //         // Success হলে loop break
            //         break;
            //     } catch (\Exception $e) {
            //         $attempt++;
            //         Log::error("Failed to send email. Attempt {$attempt}. Error: " . $e->getMessage());
            //         sleep(2); // short delay before retry
            //     }
            // }

            // // Final failure logging
            // if ($attempt === $maxRetries) {
            //     Log::error("Giving up sending email to {$data['email']} after {$maxRetries} attempts.");
            //     // Optional: push to dead-letter topic
            // }
        });
    }
}
