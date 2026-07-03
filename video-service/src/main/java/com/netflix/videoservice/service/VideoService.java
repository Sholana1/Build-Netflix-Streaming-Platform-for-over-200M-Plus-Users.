package com.netflix.videoservice.service;

import com.netflix.videoservice.event.VideoUploadedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.File;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class VideoService {
    private final S3Client s3Client;
    private final KafkaTemplate<String, VideoUploadedEvent> kafkaTemplate;

    @Value("${aws.s3.bucket-name}")
    private String bucketName;

    private static final String VIDEO_UPLOADED_TOPIC = "video.uploaded";

    /**
     * Upload video to AWS s3 and publish VideoUploadedEvent to kafka
     * Receive multipart video file
     * Generate unique s3 key
     * Upload to S3
     * Publish VideoUploadEvent to kafka
     * Encoding Service picks up and start
     */
    public String uploadVideo(String movieId, MultipartFile file) throws IOException {
        log.info("Starting video upload for movie: {} file: {}", movieId, file.getOriginalFilename());

        // Generate a unique s3 key for raw video
        String videoKey = "raw/" + movieId + "/" + UUID.randomUUID() + "_" + file.getOriginalFilename();

        // Save the file to our own temporary disk file synchronously
        File tempFile = File.createTempFile("upload-", ".tmp");
        file.transferTo(tempFile);

        // Extract necessary metadata before the request thread finishes
        String contentType = file.getContentType();
        long fileSize = file.getSize();
        String originalFilename = file.getOriginalFilename();

        // Run the slow S3 upload in a background thread
        CompletableFuture.runAsync(() -> {
            try {
                PutObjectRequest putObjectRequest = PutObjectRequest.builder()
                        .bucket(bucketName)
                        .key(videoKey)
                        .contentType(contentType)
                        .contentLength(fileSize)
                        .build();
                s3Client.putObject(putObjectRequest, RequestBody.fromFile(tempFile));
                log.info("Video uploaded to s3 successfully, key: {}", videoKey);

                VideoUploadedEvent event = VideoUploadedEvent.builder()
                        .movieId(movieId)
                        .videoKey(videoKey)
                        .bucketName(bucketName)
                        .originalFileName(originalFilename)
                        .fileSizeBytes(fileSize)
                        .build();
                kafkaTemplate.send(VIDEO_UPLOADED_TOPIC, movieId, event);
                log.info("Video uploaded event published for movie: {}", movieId);
            } catch (Exception e) {
                log.error("Failed to upload video to S3 asynchronously for movie: {}", movieId, e);
            } finally {
                // Always clean up our temporary disk file
                if (tempFile.exists()) {
                    tempFile.delete();
                }
            }
        });

        // Return immediately so the user doesn't wait
        return videoKey;

    }

}
