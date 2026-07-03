package com.netflix.encodingservice.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class VideoEncodedEvent {
    private String movieId;
    private String hlsUr; // Master playlist URL for streaming
    private String masterPlayListKey; // S# key if master.m3u8
    private boolean success;
    private String errorMessage; // if encoding failed
}
