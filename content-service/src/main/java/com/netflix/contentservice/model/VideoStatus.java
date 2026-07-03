package com.netflix.contentservice.model;

/**
 * Track the video processing lifecycle
 *
 * FLOW:
 * PENDING -> UPLOADED -> ENCODING -> ENCODED -> READY -> FAILD
 */

public enum VideoStatus {
    PENDING,
    UPLOADED,
    ENCODING,
    ENCODED,
    READY,
    FAILED
}
