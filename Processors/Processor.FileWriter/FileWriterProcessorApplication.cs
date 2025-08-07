using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Processor.FileWriter.Models;
using Processor.FileWriter.Services;
using Shared.Correlation;
using Shared.Models;
using Shared.Processor.Application;
using Shared.Processor.Models;
using Shared.Processor.Utilities;

namespace Processor.FileWriter;

/// <summary>
/// FileWriter processor implementation that handles writing files from cache data
/// Follows the BaseProcessorApplication pattern for console applications
/// </summary>
public class FileWriterProcessorApplication : BaseProcessorApplication
{
    /// <summary>
    /// Override to add console logging for debugging
    /// </summary>
    protected override void ConfigureLogging(ILoggingBuilder logging)
    {
        // Add console logging for debugging - this will work alongside OpenTelemetry
        logging.AddConsole();
        logging.SetMinimumLevel(LogLevel.Debug);

        // Call base implementation
        base.ConfigureLogging(logging);
    }

    /// <summary>
    /// Override to register FileWriter-specific services
    /// </summary>
    protected override void ConfigureServices(IServiceCollection services, IConfiguration configuration)
    {
        // Call base implementation first
        base.ConfigureServices(services, configuration);

        // Register FileWriter-specific services
        services.AddSingleton<IFileWriterProcessorMetricsService, FileWriterProcessorMetricsService>();
    }

    /// <summary>
    /// Override to initialize file writer-specific metrics services
    /// </summary>
    protected override async Task InitializeCustomMetricsServicesAsync()
    {
        // Initialize file writer metrics service to ensure meters are registered with OpenTelemetry
        var fileWriterMetricsService = ServiceProvider.GetRequiredService<IFileWriterProcessorMetricsService>();

        // Call base implementation
        await base.InitializeCustomMetricsServicesAsync();
    }

    /// <summary>
    /// Concrete implementation of the activity processing logic for file writing
    /// This is where the specific file writing business logic is implemented
    /// </summary>
    protected override async Task<IEnumerable<ProcessedActivityData>> ProcessActivityDataAsync(
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        List<AssignmentModel> entities,
        string inputData, // Contains cacheData from FileReader
        Guid correlationId,
        CancellationToken cancellationToken = default)
    {
        var logger = ServiceProvider.GetRequiredService<ILogger<FileWriterProcessorApplication>>();
        var processingStart = DateTime.UtcNow;
        
        logger.LogInformationWithCorrelation(
            "Starting file writing process - ProcessorId: {ProcessorId}, StepId: {StepId}, ExecutionId: {ExecutionId}",
            processorId, stepId, executionId);
        
        try
        {
            // 1. Extract configuration from AddressEntity
            var config = await ExtractConfigurationFromAddressEntityAsync(entities, logger);
            
            // 2. Validate configuration
            await ValidateConfigurationAsync(config, logger);
            
            // 3. Parse input data (single cacheData from FileReader)
            var cacheData = await ParseInputCacheDataAsync(inputData, logger);

            // 4. Process and write the single file
            var result = await ProcessSingleCacheDataWithExceptionHandlingAsync(
                cacheData, config, processorId, orchestratedFlowEntityId, stepId,
                executionId, correlationId, logger, cancellationToken);

            var results = new List<ProcessedActivityData> { result };

            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogInformationWithCorrelation(
                "Completed file writing process in {Duration}ms - Processed single file",
                processingDuration.TotalMilliseconds);

            return results;
        }
        catch (Exception ex)
        {
            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogErrorWithCorrelation(ex,
                "Error in file writing process after {Duration}ms - ProcessorId: {ProcessorId}, StepId: {StepId}, ExecutionId: {ExecutionId}",
                processingDuration.TotalMilliseconds, processorId, stepId, executionId);
            throw;
        }
    }

    /// <summary>
    /// Extract configuration from AddressEntity
    /// </summary>
    private async Task<FileWriterConfiguration> ExtractConfigurationFromAddressEntityAsync(
        List<AssignmentModel> entities, ILogger logger)
    {
        logger.LogDebugWithCorrelation("Extracting configuration from {EntityCount} entities", entities.Count);

        // Find the AddressAssignmentModel (should be the first one based on processor patterns)
        var addressAssignment = entities.OfType<AddressAssignmentModel>().FirstOrDefault();
        if (addressAssignment == null)
        {
            throw new InvalidOperationException("No AddressAssignmentModel found in entities collection");
        }

        var addressModel = addressAssignment.Address;
        logger.LogDebugWithCorrelation("Found AddressAssignmentModel - ConnectionString: {ConnectionString}",
            addressModel.ConnectionString);

        // Parse the Payload JSON if it exists
        JsonElement root = default;
        if (!string.IsNullOrEmpty(addressModel.Payload))
        {
            try
            {
                root = JsonSerializer.Deserialize<JsonElement>(addressModel.Payload);
                logger.LogDebugWithCorrelation("Successfully parsed Payload JSON");
            }
            catch (JsonException ex)
            {
                logger.LogWarningWithCorrelation(ex, "Failed to parse Payload JSON, using defaults");
            }
        }

        // Extract configuration using shared utilities
        var config = new FileWriterConfiguration
        {
            // From ConnectionString
            OutputFolderPath = addressModel.ConnectionString,

            // From Payload JSON using shared utilities
            ProcessingMode = JsonConfigurationExtractor.GetEnumValue<FileProcessingMode>(root, "processingMode", FileProcessingMode.LeaveUnchanged),
            ProcessedExtension = JsonConfigurationExtractor.GetStringValue(root, "processedExtension", ".written"),
            BackupFolder = JsonConfigurationExtractor.GetStringValue(root, "backupFolder", string.Empty),

            // File creation options
            MinContentSize = JsonConfigurationExtractor.GetLongValue(root, "minContentSize", 0),
            MaxContentSize = JsonConfigurationExtractor.GetLongValue(root, "maxContentSize", long.MaxValue),
            DecodeContentFromBase64 = JsonConfigurationExtractor.GetBoolValue(root, "decodeContentFromBase64", false),

            // Performance options
            ProcessingTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "processingTimeoutMs", 300000),
            FileWriteTimeoutMs = JsonConfigurationExtractor.GetIntValue(root, "fileWriteTimeoutMs", 60000),

            // Advanced processing options
            MaxFilesToProcess = JsonConfigurationExtractor.GetIntValue(root, "maxFilesToProcess", 100),
            MaxFileSize = JsonConfigurationExtractor.GetLongValue(root, "maxFileSize", 100 * 1024 * 1024),

            // File writing specific options
            OverwriteExistingFiles = JsonConfigurationExtractor.GetBoolValue(root, "overwriteExistingFiles", false),
            TimestampFormat = JsonConfigurationExtractor.GetStringValue(root, "timestampFormat", "yyyyMMdd_HHmmss")
        };

        logger.LogInformationWithCorrelation(
            "Configuration extracted - OutputFolder: {OutputFolder}, ProcessingMode: {ProcessingMode}",
            config.OutputFolderPath, config.ProcessingMode);

        return await Task.FromResult(config);
    }

    /// <summary>
    /// Validate the extracted configuration
    /// </summary>
    private async Task ValidateConfigurationAsync(FileWriterConfiguration config, ILogger logger)
    {
        logger.LogDebugWithCorrelation("Validating configuration");

        if (string.IsNullOrWhiteSpace(config.OutputFolderPath))
        {
            throw new InvalidOperationException("OutputFolderPath cannot be empty");
        }

        if (config.MaxFileSize <= 0)
        {
            throw new InvalidOperationException("MaxFileSize must be greater than 0");
        }

        // Validate backup folder if needed for backup modes (aligned with other processors)
        var backupModes = new[]
        {
            FileProcessingMode.MoveToBackup,
            FileProcessingMode.CopyToBackup,
            FileProcessingMode.BackupAndMarkProcessed,
            FileProcessingMode.BackupAndDelete
        };

        if (backupModes.Contains(config.ProcessingMode))
        {
            if (string.IsNullOrEmpty(config.BackupFolder))
            {
                throw new InvalidOperationException($"BackupFolder is required for ProcessingMode: {config.ProcessingMode}");
            }

            try
            {
                if (!Directory.Exists(config.BackupFolder))
                {
                    Directory.CreateDirectory(config.BackupFolder);
                    logger.LogInformationWithCorrelation("Created backup folder: {BackupFolder}", config.BackupFolder);
                }
            }
            catch (Exception ex)
            {
                logger.LogErrorWithCorrelation(ex, "Error creating backup folder: {BackupFolder}", config.BackupFolder);
                throw;
            }
        }

        logger.LogDebugWithCorrelation("Configuration validation completed successfully");
        await Task.CompletedTask;
    }

    /// <summary>
    /// Parse input data containing single cacheData from FileReader
    /// </summary>
    private async Task<object> ParseInputCacheDataAsync(string inputData, ILogger logger)
    {
        logger.LogDebugWithCorrelation("Parsing input cache data");

        if (string.IsNullOrWhiteSpace(inputData))
        {
            throw new InvalidOperationException("Input data is empty - FileWriter expects cache data from FileReader");
        }

        try
        {
            // Parse as single JSON object (FileWriter processes one file at a time)
            var jsonElement = JsonSerializer.Deserialize<JsonElement>(inputData);

            logger.LogInformationWithCorrelation("Successfully parsed cache data item");
            return await Task.FromResult(jsonElement);
        }
        catch (JsonException ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to parse input cache data as JSON");
            throw new InvalidOperationException("Invalid JSON format in input data", ex);
        }
    }



    /// <summary>
    /// Process a single cache data item with exception handling
    /// </summary>
    private async Task<ProcessedActivityData> ProcessSingleCacheDataWithExceptionHandlingAsync(
        object cacheDataItem,
        FileWriterConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var metricsService = ServiceProvider.GetRequiredService<IFileWriterProcessorMetricsService>();
        var processingStart = DateTime.UtcNow;

        try
        {
            metricsService.IncrementActiveWriting();

            var result = await ProcessSingleCacheDataAsync(
                cacheDataItem, config, processorId, orchestratedFlowEntityId, stepId,
                executionId, correlationId, logger, cancellationToken);

            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogDebugWithCorrelation(
                "Successfully processed cache data item in {Duration}ms",
                processingDuration.TotalMilliseconds);

            return result;
        }
        catch (Exception ex)
        {
            var processingDuration = DateTime.UtcNow - processingStart;
            logger.LogErrorWithCorrelation(ex,
                "Error processing cache data item after {Duration}ms",
                processingDuration.TotalMilliseconds);

            metricsService.RecordWritingError("ProcessingError", "unknown");

            // Return error result
            return new ProcessedActivityData
            {
                Result = $"Error processing cache data: {ex.Message}",
                Status = ActivityExecutionStatus.Failed,
                Data = new { }, // No cache data output for FileWriter
                ProcessorName = "FileWriterProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }
        finally
        {
            metricsService.DecrementActiveWriting();
        }
    }

    /// <summary>
    /// Process a single cache data item and write the file
    /// </summary>
    private async Task<ProcessedActivityData> ProcessSingleCacheDataAsync(
        object cacheDataItem,
        FileWriterConfiguration config,
        Guid processorId,
        Guid orchestratedFlowEntityId,
        Guid stepId,
        Guid executionId,
        Guid correlationId,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var metricsService = ServiceProvider.GetRequiredService<IFileWriterProcessorMetricsService>();
        var processingStart = DateTime.UtcNow;

        // Parse cache data structure
        var cacheData = ParseCacheDataStructure(cacheDataItem, logger);

        // Extract file information
        var fileInfo = ExtractFileInfoFromCacheData(cacheData, config, logger);

        // Always validate file content (simplified from other processors)
        var validationStart = DateTime.UtcNow;
        await ValidateFileContentAsync(fileInfo, config, logger);
        var validationDuration = DateTime.UtcNow - validationStart;
        metricsService.RecordContentValidation(validationDuration.TotalMilliseconds,
            fileInfo.FileContent.Length, fileInfo.FileExtension);

        // Always create output directory (simplified from other processors)
        var dirCreationStart = DateTime.UtcNow;
        await CreateOutputDirectoryAsync(config.OutputFolderPath, logger);
        var dirCreationDuration = DateTime.UtcNow - dirCreationStart;
        metricsService.RecordDirectoryCreation(dirCreationDuration.TotalMilliseconds, config.OutputFolderPath);

        // Generate output file path
        var outputFilePath = GenerateOutputFilePath(fileInfo, config, logger);

        // Check if file already exists and handle accordingly
        if (File.Exists(outputFilePath) && !config.OverwriteExistingFiles)
        {
            logger.LogWarningWithCorrelation("File already exists and overwrite is disabled: {FilePath}", outputFilePath);
            metricsService.RecordFileSkipped(fileInfo.FileExtension, config.ProcessingMode.ToString());

            return new ProcessedActivityData
            {
                Result = $"File '{Path.GetFileName(outputFilePath)}' skipped - already exists at '{outputFilePath}'",
                Status = ActivityExecutionStatus.Failed,
                Data = new { }, // No cache data output for FileWriter
                ProcessorName = "FileWriterProcessor",
                Version = "1.0",
                ExecutionId = Guid.NewGuid()
            };
        }

        // Write the file
        var writeStart = DateTime.UtcNow;
        await WriteFileAsync(outputFilePath, fileInfo, config, logger, cancellationToken);
        var writeDuration = DateTime.UtcNow - writeStart;
        metricsService.RecordFileWrite(writeDuration.TotalMilliseconds, fileInfo.FileContent.Length, fileInfo.FileExtension);

        // Always validate written file (simplified from other processors)
        await ValidateWrittenFileAsync(outputFilePath, fileInfo, logger);

        // Post-process the file
        var postProcessStart = DateTime.UtcNow;
        await PostProcessFileAsync(outputFilePath, config, logger);
        var postProcessDuration = DateTime.UtcNow - postProcessStart;
        metricsService.RecordFilePostProcessing(postProcessDuration.TotalMilliseconds, config.ProcessingMode.ToString(), fileInfo.FileExtension);

        // Record successful processing
        var totalDuration = DateTime.UtcNow - processingStart;
        var throughput = fileInfo.FileContent.Length / Math.Max(totalDuration.TotalSeconds, 0.001);
        metricsService.RecordFileWritingSuccess(totalDuration.TotalMilliseconds, fileInfo.FileContent.Length, throughput, fileInfo.FileType, config.ProcessingMode.ToString());

        return new ProcessedActivityData
        {
            Result = $"File '{Path.GetFileName(outputFilePath)}' written successfully to '{outputFilePath}' ({fileInfo.FileContent.Length} bytes)",
            Status = ActivityExecutionStatus.Completed,
            Data = new { }, // No cache data output for FileWriter
            ProcessorName = "FileWriterProcessor",
            Version = "1.0",
            ExecutionId = Guid.NewGuid()
        };
    }

    /// <summary>
    /// Parse cache data structure from JSON
    /// </summary>
    private Dictionary<string, object> ParseCacheDataStructure(object cacheDataItem, ILogger logger)
    {
        try
        {
            if (cacheDataItem is JsonElement jsonElement)
            {
                var jsonString = jsonElement.GetRawText();
                var result = JsonSerializer.Deserialize<Dictionary<string, object>>(jsonString);
                return result ?? new Dictionary<string, object>();
            }

            if (cacheDataItem is Dictionary<string, object> dict)
            {
                return dict;
            }

            // Try to serialize and deserialize to normalize the structure
            var serialized = JsonSerializer.Serialize(cacheDataItem);
            var deserialized = JsonSerializer.Deserialize<Dictionary<string, object>>(serialized);
            return deserialized ?? new Dictionary<string, object>();
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to parse cache data structure");
            throw new InvalidOperationException("Invalid cache data structure", ex);
        }
    }

    /// <summary>
    /// Extract file information from cache data
    /// </summary>
    private ProcessedFileInfo ExtractFileInfoFromCacheData(Dictionary<string, object> cacheData, FileWriterConfiguration config, ILogger logger)
    {
        try
        {
            // Extract file metadata (from FileReader output structure)
            var fileMetadata = ExtractNestedObject(cacheData, "fileMetadata");
            var fileContent = ExtractNestedObject(cacheData, "fileContent");

            var fileInfo = new ProcessedFileInfo
            {
                FileName = GetStringValue(fileMetadata, "fileName", "unknown_file"),
                FilePath = GetStringValue(fileMetadata, "filePath", ""),
                FileSize = GetLongValue(fileMetadata, "fileSize", 0),
                CreatedDate = GetDateTimeValue(fileMetadata, "createdDate", DateTime.UtcNow),
                ModifiedDate = GetDateTimeValue(fileMetadata, "modifiedDate", DateTime.UtcNow),
                FileExtension = GetStringValue(fileMetadata, "fileExtension", ""),
                DetectedMimeType = GetStringValue(fileMetadata, "detectedMimeType", "application/octet-stream"),
                FileType = GetStringValue(fileMetadata, "fileType", "unknown"),
                ContentHash = GetStringValue(fileMetadata, "contentHash", "")
            };

            // Extract and decode file content
            var binaryData = GetStringValue(fileContent, "binaryData", "");
            var encoding = GetStringValue(fileContent, "encoding", "base64");

            if (config.DecodeContentFromBase64 && encoding == "base64" && !string.IsNullOrEmpty(binaryData))
            {
                fileInfo.FileContent = Convert.FromBase64String(binaryData);
            }
            else if (!string.IsNullOrEmpty(binaryData))
            {
                // Assume it's already binary or text
                fileInfo.FileContent = System.Text.Encoding.UTF8.GetBytes(binaryData);
            }
            else
            {
                fileInfo.FileContent = Array.Empty<byte>();
            }

            logger.LogDebugWithCorrelation(
                "Extracted file info - Name: {FileName}, Size: {FileSize}, Type: {FileType}",
                fileInfo.FileName, fileInfo.FileSize, fileInfo.FileType);

            return fileInfo;
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to extract file info from cache data");
            throw new InvalidOperationException("Invalid file data in cache", ex);
        }
    }

    /// <summary>
    /// Validate file content before writing
    /// </summary>
    private async Task ValidateFileContentAsync(ProcessedFileInfo fileInfo, FileWriterConfiguration config, ILogger logger)
    {
        // Check content size limits
        if (fileInfo.FileContent.Length < config.MinContentSize)
        {
            throw new InvalidOperationException($"File content size {fileInfo.FileContent.Length} is below minimum {config.MinContentSize}");
        }

        if (fileInfo.FileContent.Length > config.MaxContentSize)
        {
            throw new InvalidOperationException($"File content size {fileInfo.FileContent.Length} exceeds maximum {config.MaxContentSize}");
        }

        // Check maximum file size
        if (fileInfo.FileContent.Length > config.MaxFileSize)
        {
            throw new InvalidOperationException($"File size {fileInfo.FileContent.Length} exceeds maximum allowed {config.MaxFileSize}");
        }

        logger.LogDebugWithCorrelation("File content validation passed for {FileName}", fileInfo.FileName);
        await Task.CompletedTask;
    }

    /// <summary>
    /// Create output directory if it doesn't exist
    /// </summary>
    private async Task CreateOutputDirectoryAsync(string directoryPath, ILogger logger)
    {
        try
        {
            if (!Directory.Exists(directoryPath))
            {
                Directory.CreateDirectory(directoryPath);
                logger.LogInformationWithCorrelation("Created output directory: {DirectoryPath}", directoryPath);
            }
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to create output directory: {DirectoryPath}", directoryPath);
            throw new InvalidOperationException($"Cannot create output directory: {directoryPath}", ex);
        }

        await Task.CompletedTask;
    }

    /// <summary>
    /// Generate output file path based on configuration
    /// </summary>
    private string GenerateOutputFilePath(ProcessedFileInfo fileInfo, FileWriterConfiguration config, ILogger logger)
    {
        // Use filename from cache data directly (simplified from other processors)
        var fileName = fileInfo.FileName;

        // Ensure extension is preserved
        if (!fileName.Contains('.') && !string.IsNullOrEmpty(fileInfo.FileExtension))
        {
            fileName += fileInfo.FileExtension;
        }

        var outputPath = Path.Combine(config.OutputFolderPath, fileName);

        logger.LogDebugWithCorrelation("Generated output path: {OutputPath}", outputPath);
        return outputPath;
    }

    /// <summary>
    /// Write file content to disk
    /// </summary>
    private async Task WriteFileAsync(string filePath, ProcessedFileInfo fileInfo, FileWriterConfiguration config, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            cts.CancelAfter(TimeSpan.FromMilliseconds(config.FileWriteTimeoutMs));

            await File.WriteAllBytesAsync(filePath, fileInfo.FileContent, cts.Token);

            // Always preserve original metadata (simplified from other processors)
            var fileInfo_system = new FileInfo(filePath);
            fileInfo_system.CreationTime = fileInfo.CreatedDate;
            fileInfo_system.LastWriteTime = fileInfo.ModifiedDate;

            logger.LogInformationWithCorrelation(
                "Successfully wrote file: {FilePath}, Size: {Size} bytes",
                filePath, fileInfo.FileContent.Length);
        }
        catch (OperationCanceledException)
        {
            logger.LogErrorWithCorrelation("File write operation timed out: {FilePath}", filePath);
            throw new TimeoutException($"File write operation timed out for: {filePath}");
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Failed to write file: {FilePath}", filePath);
            throw new InvalidOperationException($"Cannot write file: {filePath}", ex);
        }
    }

    /// <summary>
    /// Validate written file
    /// </summary>
    private async Task ValidateWrittenFileAsync(string filePath, ProcessedFileInfo originalFileInfo, ILogger logger)
    {
        try
        {
            if (!File.Exists(filePath))
            {
                throw new InvalidOperationException($"Written file does not exist: {filePath}");
            }

            var writtenContent = await File.ReadAllBytesAsync(filePath);

            if (writtenContent.Length != originalFileInfo.FileContent.Length)
            {
                throw new InvalidOperationException(
                    $"Written file size mismatch. Expected: {originalFileInfo.FileContent.Length}, Actual: {writtenContent.Length}");
            }

            // Optional: Compare content hash if available
            if (!string.IsNullOrEmpty(originalFileInfo.ContentHash))
            {
                using var sha256 = System.Security.Cryptography.SHA256.Create();
                var writtenHash = Convert.ToBase64String(sha256.ComputeHash(writtenContent));

                if (writtenHash != originalFileInfo.ContentHash)
                {
                    logger.LogWarningWithCorrelation(
                        "Content hash mismatch for {FilePath}. Expected: {Expected}, Actual: {Actual}",
                        filePath, originalFileInfo.ContentHash, writtenHash);
                }
            }

            logger.LogDebugWithCorrelation("File validation passed for: {FilePath}", filePath);
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "File validation failed for: {FilePath}", filePath);
            throw;
        }
    }

    /// <summary>
    /// Post-process the written file based on configuration
    /// </summary>
    private Task PostProcessFileAsync(string filePath, FileWriterConfiguration config, ILogger logger)
    {
        try
        {
            switch (config.ProcessingMode)
            {
                case FileProcessingMode.LeaveUnchanged:
                    // Do nothing
                    break;

                case FileProcessingMode.MarkAsProcessed:
                    MarkFileAsProcessed(filePath, config.ProcessedExtension, logger);
                    break;

                case FileProcessingMode.CopyToBackup:
                    CopyToBackup(filePath, config, logger);
                    break;

                case FileProcessingMode.MoveToBackup:
                    MoveToBackup(filePath, config, logger);
                    break;

                case FileProcessingMode.BackupAndMarkProcessed:
                    CopyToBackup(filePath, config, logger);
                    MarkFileAsProcessed(filePath, config.ProcessedExtension, logger);
                    break;

                case FileProcessingMode.BackupAndDelete:
                    CopyToBackup(filePath, config, logger);
                    File.Delete(filePath);
                    logger.LogInformationWithCorrelation("Deleted file after backup: {FilePath}", filePath);
                    break;

                default:
                    logger.LogWarningWithCorrelation("Unknown processing mode: {ProcessingMode}", config.ProcessingMode);
                    break;
            }

            logger.LogDebugWithCorrelation("Post-processing completed for: {FilePath}", filePath);
        }
        catch (Exception ex)
        {
            logger.LogErrorWithCorrelation(ex, "Post-processing failed for: {FilePath}", filePath);
            throw;
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Mark file as processed by adding extension
    /// </summary>
    private void MarkFileAsProcessed(string filePath, string processedExtension, ILogger logger)
    {
        var processedPath = filePath + processedExtension;
        File.Move(filePath, processedPath);
        logger.LogInformationWithCorrelation("Marked file as processed: {ProcessedPath}", processedPath);
    }

    /// <summary>
    /// Copy file to backup folder with timestamped naming
    /// </summary>
    private void CopyToBackup(string filePath, FileWriterConfiguration config, ILogger logger)
    {
        if (!Directory.Exists(config.BackupFolder))
        {
            Directory.CreateDirectory(config.BackupFolder);
        }

        var fileName = Path.GetFileName(filePath);
        var nameWithoutExt = Path.GetFileNameWithoutExtension(fileName);
        var extension = Path.GetExtension(fileName);
        var timestamp = DateTime.UtcNow.ToString(config.TimestampFormat);
        var backupFileName = $"{nameWithoutExt}_{timestamp}{extension}";
        var backupPath = Path.Combine(config.BackupFolder, backupFileName);

        // Handle unlikely timestamp collisions
        var counter = 1;
        while (File.Exists(backupPath))
        {
            backupPath = Path.Combine(config.BackupFolder, $"{nameWithoutExt}_{timestamp}_{counter}{extension}");
            counter++;
        }

        File.Copy(filePath, backupPath);
        logger.LogInformationWithCorrelation("Copied file to backup: {BackupPath}", backupPath);
    }

    /// <summary>
    /// Move file to backup folder with timestamped naming
    /// </summary>
    private void MoveToBackup(string filePath, FileWriterConfiguration config, ILogger logger)
    {
        if (!Directory.Exists(config.BackupFolder))
        {
            Directory.CreateDirectory(config.BackupFolder);
        }

        var fileName = Path.GetFileName(filePath);
        var nameWithoutExt = Path.GetFileNameWithoutExtension(fileName);
        var extension = Path.GetExtension(fileName);
        var timestamp = DateTime.UtcNow.ToString(config.TimestampFormat);
        var backupFileName = $"{nameWithoutExt}_{timestamp}{extension}";
        var backupPath = Path.Combine(config.BackupFolder, backupFileName);

        // Handle unlikely timestamp collisions
        var counter = 1;
        while (File.Exists(backupPath))
        {
            backupPath = Path.Combine(config.BackupFolder, $"{nameWithoutExt}_{timestamp}_{counter}{extension}");
            counter++;
        }

        File.Move(filePath, backupPath);
        logger.LogInformationWithCorrelation("Moved file to backup: {BackupPath}", backupPath);
    }



    // Helper methods for extracting values from nested objects
    private Dictionary<string, object> ExtractNestedObject(Dictionary<string, object> source, string key)
    {
        if (source.TryGetValue(key, out var value))
        {
            if (value is JsonElement jsonElement && jsonElement.ValueKind == JsonValueKind.Object)
            {
                var result = new Dictionary<string, object>();
                foreach (var property in jsonElement.EnumerateObject())
                {
                    result[property.Name] = property.Value;
                }
                return result;
            }

            if (value is Dictionary<string, object> dict)
            {
                return dict;
            }

            // Try to deserialize as object
            try
            {
                var serialized = JsonSerializer.Serialize(value);
                var deserialized = JsonSerializer.Deserialize<Dictionary<string, object>>(serialized);
                return deserialized ?? new Dictionary<string, object>();
            }
            catch
            {
                return new Dictionary<string, object>();
            }
        }

        return new Dictionary<string, object>();
    }

    private string GetStringValue(Dictionary<string, object> source, string key, string defaultValue)
    {
        if (source.TryGetValue(key, out var value))
        {
            if (value is JsonElement jsonElement)
            {
                return jsonElement.ValueKind == JsonValueKind.String ? jsonElement.GetString() ?? defaultValue : defaultValue;
            }
            return value?.ToString() ?? defaultValue;
        }
        return defaultValue;
    }

    private long GetLongValue(Dictionary<string, object> source, string key, long defaultValue)
    {
        if (source.TryGetValue(key, out var value))
        {
            if (value is JsonElement jsonElement)
            {
                return jsonElement.ValueKind == JsonValueKind.Number ? jsonElement.GetInt64() : defaultValue;
            }

            if (long.TryParse(value?.ToString(), out var result))
            {
                return result;
            }
        }
        return defaultValue;
    }

    private DateTime GetDateTimeValue(Dictionary<string, object> source, string key, DateTime defaultValue)
    {
        if (source.TryGetValue(key, out var value))
        {
            if (value is JsonElement jsonElement)
            {
                if (jsonElement.ValueKind == JsonValueKind.String && DateTime.TryParse(jsonElement.GetString(), out var result))
                {
                    return result;
                }
            }

            if (DateTime.TryParse(value?.ToString(), out var parsed))
            {
                return parsed;
            }
        }
        return defaultValue;
    }
}
