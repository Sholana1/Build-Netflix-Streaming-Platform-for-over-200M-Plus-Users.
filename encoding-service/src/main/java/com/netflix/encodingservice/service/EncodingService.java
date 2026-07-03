package com.netflix.encodingservice.service;

import com.netflix.encodingservice.event.VideoEncodedEvent;
import com.netflix.encodingservice.event.VideoUploadedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.FileOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;

@Service
@Slf4j
@RequiredArgsConstructor
public class EncodingService {
    private final S3Client s3Client;
    private final KafkaTemplate<String, VideoEncodedEvent> kafkaTemplate;

    @Value("${aws.s3.bucket-name}")
    private String bucketName;

    @Value("${ffmpeg.path}")
    private String ffmpegPath;

    @Value("${encoding.base-path}")
    private String basePath;

    private static final String VIDEO_ENCODED_TOPIC = "video.encoded";

    // video quality to encode
    // format: resolution, bitrate, height
    private static final List<int[]> VIDEO_QUALITIES = Arrays.asList(
            new int[]{1920, 5000, 1080},
            new int[]{1200, 2000, 720}, //720p - 2000k bitrate
            new int[]{854, 1200, 480},
            new int[]{640, 800, 360}
    );

    /**
     *  Main encoding pipeline
     *
     *  Steps
     *  download the raw video from s3
     *  Encode to multiple qualities using FFmpeg
     *  Generate HLS playlist (mu8) for each quality
     *  Create a master playlist.
     *  Upload all encoded files to s3
     *  Publish video encoded to kafka
     */

    public void encodeVideo(VideoUploadedEvent event) {
        log.info("Starting encoding platform for movie: {}", event.getMovieId());

        // Create a unique path for video
        String jobPath = basePath + "/" + event.getMovieId();

        try{
            Files.createDirectories(Paths.get(jobPath));
            Files.createDirectories(Paths.get(jobPath + "/encoded"));

            // Download raw video from s3
            String localVideoPath = jobPath + "/raw_video.mp4";
            downloadFromS3(event.getBucketName(), event.getVideoKey(), localVideoPath);
            log.info("Raw video downloaded to: {}", localVideoPath);

            // Encode to multiple quality and generate HLS
            for(int [] qualites: VIDEO_QUALITIES) {
                int width = qualites[0];
                int bitrate = qualites[1];
                int height = qualites[2];

                String qualityDir = jobPath + "/encoded/" + height + "p";
                Files.createDirectories(Paths.get(qualityDir));

                encodeToHLS(localVideoPath, qualityDir, width, height, bitrate);
                log.info("Encoded {}p successfully", height);

            }

            // Generate master playlist
            String masterPlayListPath = jobPath + "/encoded/master.m3u8";
            generateMasterPlayList(masterPlayListPath);
            log.info("Master Playlist generated");

            //Upload all resources file to s3
            String encodedPrefix = "encoded/" + event.getMovieId() + "/";
            uploadEncodedFileToS3(jobPath + "/encoded", encodedPrefix);
            log.info("All encoded files uploaded to S3");

            // Publish VideoEncoded Event
            String masterPlayListKey = encodedPrefix + "master.m3u8";
            String hlsUrl = "https://" + bucketName + ".s3.amazonaws.com/" + masterPlayListKey;

            VideoEncodedEvent encodedEvent = VideoEncodedEvent.builder()
                    .movieId(event.getMovieId())
                    .hlsUr(hlsUrl)
                    .masterPlayListKey(masterPlayListKey)
                    .success(true)
                    .errorMessage(null)
                    .build();
            kafkaTemplate.send(VIDEO_ENCODED_TOPIC, event.getMovieId(), encodedEvent);
            log.info("Video encoded event published for movie: {}", event.getMovieId());

        } catch (Exception e) {
            log.error("Encoding failed for movie: {} - {}", event.getMovieId(), e.getMessage());
            VideoEncodedEvent failureEvent = VideoEncodedEvent.builder()
                    .movieId(event.getMovieId())
                    .hlsUr(null)
                    .masterPlayListKey(null)
                    .success(false)
                    .errorMessage(e.getMessage())
                    .build();
            kafkaTemplate.send(VIDEO_ENCODED_TOPIC, event.getMovieId(), failureEvent);
            log.info("Video encoded event failed for movie: {}", event.getMovieId());
        }
        finally {
            cleanupTemFiles(jobPath);
        }

    }

    private void downloadFromS3(String sourceBucketName, String s3key, String localPath) throws IOException {
        GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                .bucket(sourceBucketName)
                .key(s3key)
                .build();
                
        try (software.amazon.awssdk.core.ResponseInputStream<software.amazon.awssdk.services.s3.model.GetObjectResponse> s3is = s3Client.getObject(getObjectRequest);
             FileOutputStream fos = new FileOutputStream(localPath)) {
            byte[] read_buf = new byte[65536]; // 64KB buffer
            int read_len;
            while ((read_len = s3is.read(read_buf)) > 0) {
                fos.write(read_buf, 0, read_len);
            }
        }
    }

    private void encodeToHLS(String inputPath, String outputDir, int width, int height, int bitrate) throws IOException, InterruptedException {
        String playListPath = outputDir + "/playlist.m3u8";
        String segmentPattern = outputDir + "/segment_%03d.ts";

        List<String> command = Arrays.asList(
                ffmpegPath,
                "-i", inputPath,
                "-vf", "scale=" + width + ":" + height,
                "-c:v", "libx264",
                "-b:v", bitrate + "k",
                "-c:a", "aac",
                "-b:a", "128k",
                "-hls_time", "10",
                "-hls_list_size", "0",
                "-hls_segment_filename", segmentPattern,
                "-f", "hls",
                playListPath
        );
        ProcessBuilder processBuilder = new ProcessBuilder(command);
        processBuilder.redirectErrorStream(true);
        Process process = processBuilder.start();
        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new RuntimeException("FFmpeg encoding failed with exit code: "+ exitCode);
        }
    }

    private void generateMasterPlayList(String masterPlaylistPath) throws IOException {
        StringBuilder master = new StringBuilder();
        master.append("#EXTM3U\n");
        master.append("EXT-X-VERSION:3\n\n");

        int[][] qualities = {
                {1920, 5000, 1080}, {1200, 2000, 720},
                {854, 1200, 480}, {640, 800, 360}
        };

        for(int [] q: qualities){
            int width = q[0];
            int bitrate = q[1];
            int height = q[2];

            master.append("#EXT-X-STREAM-INF:BANDWIDTH=")
                    .append(bitrate*1000)
                    .append(",RESOLUTION=")
                    .append(width)
                    .append("x")
                    .append(height)
                    .append(",CODECS=\"avc1.42e01e,mp4a.40.2\"\n");
            master.append(height).append("p/playlist.m3u8\n\n");
        }

        Files.writeString(Paths.get(masterPlaylistPath), master.toString());
    }

    private void uploadEncodedFileToS3(String localDir, String s3Prefix) throws IOException {
        File directory = new File(localDir);
        uploadDirectoryToS3(directory, localDir, s3Prefix);
    }

    private void uploadDirectoryToS3(File dir, String baseDir, String s3Prefix) throws IOException{
        for (File file: dir.listFiles()) {
            if (file.isDirectory()){
                uploadDirectoryToS3(file, baseDir, s3Prefix);
            }else {
                String basePathAbs = new File(baseDir).getAbsolutePath();
                String relativePath = file.getAbsolutePath()
                        .substring(basePathAbs.length() + 1)
                        .replace("\\", "/");
                String s3Key = s3Prefix + relativePath;

                String contentType = file.getName().endsWith(".m3u8")
                        ? "application/x-mpegURL"
                        : "video/MP2T";
                PutObjectRequest putObjectRequest = PutObjectRequest.builder()
                        .bucket(bucketName)
                        .key(s3Key)
                        .contentType(contentType)
                        .build();

                s3Client.putObject(putObjectRequest, RequestBody.fromFile(file));
                log.debug("Uploaded: {}", s3Key);
            }
        }
    }

    private void cleanupTemFiles(String jobPath) {
        try{
            Path dirPath = Paths.get(jobPath);
            if (Files.exists(dirPath)) {
                Files.walk(dirPath)
                        .sorted(java.util.Comparator.reverseOrder())
                        .map(Path::toFile)
                        .forEach(File::delete);
                log.info("Temp files cleaned up for job: {}", jobPath);
            }
        }catch (IOException e){
            log.warn("Failed to cleanup temp files: {}", e.getMessage());
        }
    }

}
