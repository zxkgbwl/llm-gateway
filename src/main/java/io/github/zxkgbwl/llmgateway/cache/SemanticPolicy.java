package io.github.zxkgbwl.llmgateway.cache;

import java.util.regex.Pattern;

public final class SemanticPolicy {

    private SemanticPolicy() {}

    private static final Pattern DIGIT = Pattern.compile("\\d");
    private static final Pattern TIME = Pattern.compile(
            "(?i)\\b(today|tonight|tomorrow|yesterday|now|currently|current|latest|recent|recently"
                    + "|this (week|month|year))\\b|今天|明天|昨天|现在|最新|最近|目前|本周|本月|今年");

    public static boolean eligible(String question) {
        return !DIGIT.matcher(question).find() && !TIME.matcher(question).find();
    }

}
