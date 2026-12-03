package com.fpt.kepware.service.alert;

/**
 * Whitelisted, side-effect-free math and helper functions exposed to MVEL business rules.
 */
public final class MvelMathHelpers {

    private MvelMathHelpers() {
    }

    public static double abs(Number value) {
        return value == null ? 0.0 : Math.abs(value.doubleValue());
    }

    public static double min(Number a, Number b) {
        if (a == null && b == null) {
            return 0.0;
        }
        if (a == null) {
            return b.doubleValue();
        }
        if (b == null) {
            return a.doubleValue();
        }
        return Math.min(a.doubleValue(), b.doubleValue());
    }

    public static double max(Number a, Number b) {
        if (a == null && b == null) {
            return 0.0;
        }
        if (a == null) {
            return b.doubleValue();
        }
        if (b == null) {
            return a.doubleValue();
        }
        return Math.max(a.doubleValue(), b.doubleValue());
    }

    public static long round(Number value) {
        return value == null ? 0L : Math.round(value.doubleValue());
    }

    public static double floor(Number value) {
        return value == null ? 0.0 : Math.floor(value.doubleValue());
    }

    public static double ceil(Number value) {
        return value == null ? 0.0 : Math.ceil(value.doubleValue());
    }

    public static double sqrt(Number value) {
        return value == null ? 0.0 : Math.sqrt(value.doubleValue());
    }

    public static double pow(Number base, Number exponent) {
        if (base == null || exponent == null) {
            return 0.0;
        }
        return Math.pow(base.doubleValue(), exponent.doubleValue());
    }

    public static double avg(Number... values) {
        if (values == null || values.length == 0) {
            return 0.0;
        }
        double sum = 0.0;
        int count = 0;
        for (Number v : values) {
            if (v != null) {
                sum += v.doubleValue();
                count++;
            }
        }
        return count == 0 ? 0.0 : sum / count;
    }

    public static Object coalesce(Object primary, Object fallback) {
        return primary != null ? primary : fallback;
    }
}
