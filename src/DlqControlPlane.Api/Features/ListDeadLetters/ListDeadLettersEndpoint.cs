using DeadLetterLab.Contracts.DeadLetters;
using DeadLetterLab.Contracts.Messaging;
using DeadLetterLab.DlqControlPlane.Api.Archive;
using Microsoft.AspNetCore.Http.HttpResults;

namespace DeadLetterLab.DlqControlPlane.Api.Features.ListDeadLetters;

internal static class ListDeadLettersEndpoint
{
    private const int MaxPageSize = 200;

    public static void MapListDeadLetters(this IEndpointRouteBuilder deadLetters) =>
        deadLetters.MapGet("", List).WithSummary("List dead letters, newest first");

    private static Results<Ok<DeadLetterListResponse>, ValidationProblem> List(
        DeadLetterArchive archive,
        string? status,
        string? broker,
        string? source,
        string? stage,
        string? messageId,
        string? replayOf,
        int page = 1,
        int pageSize = 50)
    {
        var errors = new Dictionary<string, string[]>();
        CheckName<DeadLetterStatus>(nameof(status), status);
        CheckName<Broker>(nameof(broker), broker);
        CheckName<DeadLetterStage>(nameof(stage), stage);

        if (page < 1)
            errors[nameof(page)] = ["Must be 1 or more."];

        if (pageSize is < 1 or > MaxPageSize)
            errors[nameof(pageSize)] = [$"Must be between 1 and {MaxPageSize}."];

        if (errors.Count > 0)
            return TypedResults.ValidationProblem(errors);

        var filter = new DeadLetterFilter(status, broker, source, stage, messageId, replayOf);
        var (items, total) = archive.List(filter, page, pageSize);
        return TypedResults.Ok(new DeadLetterListResponse([.. items.Select(DeadLetterSummary.From)], page, pageSize, total));

        void CheckName<TEnum>(string parameter, string? name)
            where TEnum : struct, Enum
        {
            if (!string.IsNullOrEmpty(name) && !EnumNames.All<TEnum>().Contains(name))
                errors[parameter] = [$"Must be one of: {string.Join(", ", EnumNames.All<TEnum>())}."];
        }
    }
}
