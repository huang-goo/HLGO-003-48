/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class TepMeasureGroupDefinition {

    public static final String GROUP_SCHEMA_VERSION = "1.0.0";

    public enum MeasureGroupType {
        CONTINUOUS("Continuous process measurements XMEAS 1-22", "3min"),
        SAMPLED_REACTOR_FEED_STREAM6("Sampled Reactor Feed Analysis (Stream 6) XMEAS 23-28", "6min"),
        SAMPLED_PURGE_GAS_ANALYSIS_STREAM9("Sampled Purge Gas Analysis (Stream 9) XMEAS 29-36", "6min"),
        SAMPLED_PRODUCT_ANALYSIS_STREAM11("Sampled Product Analysis (Stream 11) XMEAS 37-41", "15min"),
        CONTINUOUS_REACTOR_FEED_STREAM6("Continuous Reactor Feed (Stream 6 related) XMEAS 6-9", "3min"),
        CONTINUOUS_PURGE_GAS_STREAM9("Continuous Purge Gas (Stream 9 related) XMEAS 10-13", "3min"),
        CONTINUOUS_PRODUCT_ANALYSIS_STREAM11("Continuous Product Analysis (Stream 11 related) XMEAS 15-19", "3min");

        private final String description;
        private final String samplingFrequency;

        MeasureGroupType(String description, String samplingFrequency) {
            this.description = description;
            this.samplingFrequency = samplingFrequency;
        }

        public String getDescription() {
            return description;
        }

        public String getSamplingFrequency() {
            return samplingFrequency;
        }
    }

    public static final List<MeasureGroupType> ACTIVE_ANOMALY_GROUPS = Collections.unmodifiableList(
            Arrays.asList(
                    MeasureGroupType.CONTINUOUS_REACTOR_FEED_STREAM6,
                    MeasureGroupType.CONTINUOUS_PURGE_GAS_STREAM9,
                    MeasureGroupType.CONTINUOUS_PRODUCT_ANALYSIS_STREAM11
            )
    );

    public static final String ANOMALY_SCORE_KEY_STREAM6 = "anomaly_score_stream6";
    public static final String ANOMALY_SCORE_KEY_STREAM9 = "anomaly_score_stream9";
    public static final String ANOMALY_SCORE_KEY_STREAM11 = "anomaly_score_stream_11";
    public static final String GROUP_SCHEMA_VERSION_KEY = "group_schema_version";
    public static final String GROUP_MEMBER_KEY_PREFIX = "group_members_";

    private static final Map<MeasureGroupType, List<String>> GROUP_MEMBERS = initGroupMembers();

    private static Map<MeasureGroupType, List<String>> initGroupMembers() {
        Map<MeasureGroupType, List<String>> map = new LinkedHashMap<>();

        List<String> contProcessMeasurements = new ArrayList<>();
        List<String> reactorFeedAnalysisStream6 = new ArrayList<>();
        List<String> purgeGasAnalysisStream9 = new ArrayList<>();
        List<String> productAnalysisStream11 = new ArrayList<>();
        List<String> contReactorFeedAnalysisStream6 = new ArrayList<>();
        List<String> contPurgeGasAnalysisStream9 = new ArrayList<>();
        List<String> contProductAnalysisStream11 = new ArrayList<>();

        for (int i = 1; i <= 41; i++) {
            if (i <= 22) {
                contProcessMeasurements.add("xmeas_" + i);
            }
            if (i >= 23 && i <= 28) {
                reactorFeedAnalysisStream6.add("xmeas_" + i);
            }
            if (i >= 29 && i <= 36) {
                purgeGasAnalysisStream9.add("xmeas_" + i);
            }
            if (i >= 37 && i <= 41) {
                productAnalysisStream11.add("xmeas_" + i);
            }
            if (i >= 6 && i <= 9) {
                contReactorFeedAnalysisStream6.add("xmeas_" + i);
            }
            if (i >= 10 && i <= 13) {
                contPurgeGasAnalysisStream9.add("xmeas_" + i);
            }
            if (i >= 15 && i <= 19) {
                contProductAnalysisStream11.add("xmeas_" + i);
            }
        }

        map.put(MeasureGroupType.CONTINUOUS, Collections.unmodifiableList(contProcessMeasurements));
        map.put(MeasureGroupType.SAMPLED_REACTOR_FEED_STREAM6, Collections.unmodifiableList(reactorFeedAnalysisStream6));
        map.put(MeasureGroupType.SAMPLED_PURGE_GAS_ANALYSIS_STREAM9, Collections.unmodifiableList(purgeGasAnalysisStream9));
        map.put(MeasureGroupType.SAMPLED_PRODUCT_ANALYSIS_STREAM11, Collections.unmodifiableList(productAnalysisStream11));
        map.put(MeasureGroupType.CONTINUOUS_REACTOR_FEED_STREAM6, Collections.unmodifiableList(contReactorFeedAnalysisStream6));
        map.put(MeasureGroupType.CONTINUOUS_PURGE_GAS_STREAM9, Collections.unmodifiableList(contPurgeGasAnalysisStream9));
        map.put(MeasureGroupType.CONTINUOUS_PRODUCT_ANALYSIS_STREAM11, Collections.unmodifiableList(contProductAnalysisStream11));

        return Collections.unmodifiableMap(map);
    }

    private TepMeasureGroupDefinition() {
    }

    public static List<String> getGroupMembers(MeasureGroupType type) {
        return GROUP_MEMBERS.get(type);
    }

    public static String getGroupMembersCsv(MeasureGroupType type) {
        return String.join(",", getGroupMembers(type));
    }

    public static int getGroupSize(MeasureGroupType type) {
        List<String> members = getGroupMembers(type);
        return members == null ? 0 : members.size();
    }

    public static Map<String, String> buildGroupMetadataMap() {
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put(GROUP_SCHEMA_VERSION_KEY, GROUP_SCHEMA_VERSION);
        for (MeasureGroupType type : ACTIVE_ANOMALY_GROUPS) {
            metadata.put(GROUP_MEMBER_KEY_PREFIX + type.name(), getGroupMembersCsv(type));
        }
        return metadata;
    }

    public static boolean isMetadataKey(String key) {
        if (key == null) {
            return false;
        }
        if (GROUP_SCHEMA_VERSION_KEY.equals(key)) {
            return true;
        }
        return key.startsWith(GROUP_MEMBER_KEY_PREFIX);
    }
}
