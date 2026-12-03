package io.github.zxkgbwl.llmgateway.common;

/**
 * 客户端请求本身不合法（参数越界、缺字段）。
 * 继承 IllegalArgumentException：只有它会被映射成 400，其余 IllegalArgumentException
 * （网关自己的 bug）仍然是 500。
 */
public class InvalidRequestException extends IllegalArgumentException{
    public InvalidRequestException(String message) {
        super(message);
    }

    @Override
    public String toString() {
        return "Invalid Request";
    }
}
