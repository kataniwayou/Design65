using Microsoft.Extensions.Logging;
using Shared.Correlation;
using Shared.Processor.Factories;
using Shared.Processor.Models;

namespace Shared.Processor.Services;

/// <summary>
/// Simplified file coordination service using mode-specific strategies
/// Automatically selects the appropriate coordination approach based on processing mode
/// Zero configuration required - everything is automatic
/// </summary>
public class HybridFileCoordinationService
{
    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<HybridFileCoordinationService> _logger;

    public HybridFileCoordinationService(
        IServiceProvider serviceProvider,
        ILogger<HybridFileCoordinationService> logger)
    {
        _serviceProvider = serviceProvider;
        _logger = logger;
    }

    /// <summary>
    /// Main entry point for processing files with automatic coordination strategy selection
    /// </summary>
    /// <param name="directoryPath">Directory to scan for files</param>
    /// <param name="searchPattern">File search pattern (supports brace expansion)</param>
    /// <param name="fileProcessor">Function to process each file</param>
    /// <param name="processingMode">Processing mode to determine coordination strategy</param>
    /// <param name="cancellationToken">Cancellation token</param>
    /// <returns>List of files that were successfully processed by this pod</returns>
    public async Task<List<string>> ProcessFilesAsync(
        string directoryPath,
        string searchPattern,
        Func<string, Task> fileProcessor,
        FileProcessingMode processingMode,
        CancellationToken cancellationToken = default)
    {
        try
        {
            // Get coordination strategy description for logging
            var strategyDescription = CoordinationFactory.GetCoordinationStrategyDescription(processingMode);

            _logger.LogInformationWithCorrelation(
                "Starting coordinated file processing. Directory: {Directory}, Pattern: {Pattern}, Mode: {ProcessingMode}, Strategy: {Strategy}",
                directoryPath, searchPattern, processingMode, strategyDescription);

            // Create coordination strategy automatically based on processing mode
            var coordinationStrategy = CoordinationFactory.CreateForMode(processingMode, _serviceProvider);

            _logger.LogDebugWithCorrelation(
                "Using coordination strategy: {StrategyType} for processing mode: {ProcessingMode}",
                coordinationStrategy.GetType().Name, processingMode);

            // Delegate to the appropriate coordination strategy
            var processedFiles = await coordinationStrategy.ProcessFilesAsync(
                directoryPath, searchPattern, fileProcessor, cancellationToken);

            _logger.LogInformationWithCorrelation(
                "Coordinated file processing completed. Processed: {ProcessedCount} files using {Strategy}",
                processedFiles.Count, strategyDescription);

            return processedFiles;
        }
        catch (Exception ex)
        {
            _logger.LogErrorWithCorrelation(ex,
                "Coordinated file processing failed. Directory: {Directory}, Pattern: {Pattern}, Mode: {ProcessingMode}",
                directoryPath, searchPattern, processingMode);
            throw;
        }
    }

    /// <summary>
    /// Backward compatibility overload - defaults to LeaveUnchanged mode
    /// </summary>
    /// <param name="directoryPath">Directory to scan for files</param>
    /// <param name="searchPattern">File search pattern (supports brace expansion)</param>
    /// <param name="fileProcessor">Function to process each file</param>
    /// <param name="cancellationToken">Cancellation token</param>
    /// <returns>List of files that were successfully processed by this pod</returns>
    public async Task<List<string>> ProcessFilesAsync(
        string directoryPath,
        string searchPattern,
        Func<string, Task> fileProcessor,
        CancellationToken cancellationToken = default)
    {
        // Default to LeaveUnchanged mode for backward compatibility
        return await ProcessFilesAsync(directoryPath, searchPattern, fileProcessor,
            FileProcessingMode.LeaveUnchanged, cancellationToken);
    }
}
