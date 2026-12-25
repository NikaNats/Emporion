using System.Text;
using Emporion.TradeProcessor;

Console.OutputEncoding = Encoding.UTF8;

var builder = Host.CreateApplicationBuilder(args);
builder.AddTradeProcessorServices();

var host = builder.Build();
await host.RunAsync();
