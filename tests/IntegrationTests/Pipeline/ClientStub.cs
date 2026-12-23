using System.Reflection;

namespace DeadLetterLab.IntegrationTests.Pipeline;

/// <summary>
/// Stands in for the interface of a broker client. They have dozens of members, of which a test needs two or three.
/// Public and not sealed, because the runtime derives the stand-in from this class.
/// </summary>
public class ClientStub : DispatchProxy
{
    private Func<string, object?[], object?> _answer = (_, _) => null;

    /// <param name="answer">Gets the name and the arguments of each call. Null means there is nothing to return.</param>
    public static T Create<T>(Func<string, object?[], object?> answer)
        where T : class
    {
        var stub = Create<T, ClientStub>();
        ((ClientStub)(object)stub)._answer = answer;
        return stub;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        ArgumentNullException.ThrowIfNull(targetMethod);

        if (_answer(targetMethod.Name, args ?? []) is { } result)
            return result;

        if (targetMethod.ReturnType == typeof(Task))
            return Task.CompletedTask;

        return targetMethod.ReturnType == typeof(ValueTask) ? ValueTask.CompletedTask : null;
    }
}
