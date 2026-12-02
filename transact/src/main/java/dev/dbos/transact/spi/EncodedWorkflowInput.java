package dev.dbos.transact.spi;

/**
 * A workflow's arguments as they are stored.
 *
 * @param input the encoded arguments
 * @param serialization the name of the format they were encoded with
 */
public record EncodedWorkflowInput(String input, String serialization) {}
