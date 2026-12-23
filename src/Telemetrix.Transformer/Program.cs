using Telemetrix.Transformer;
using Telemetrix.Transformer.DeadLetters;

if (args is [DeadLetterCommand.Name, .. var arguments]) return await DeadLetterHost.RunAsync(arguments);

await using var app = TransformerApplication.Build(args);
await app.RunAsync();
return 0;
