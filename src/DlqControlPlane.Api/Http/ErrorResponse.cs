namespace DeadLetterLab.DlqControlPlane.Api.Http;

/// <summary>One reason why a payload was rejected.</summary>
internal sealed record ErrorResponse(string Property, string Message);
