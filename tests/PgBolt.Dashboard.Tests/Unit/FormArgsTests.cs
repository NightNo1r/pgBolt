using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Primitives;
using PgBolt.Dashboard.Forms;
using PgBolt.Dashboard.Tests.Support;

namespace PgBolt.Dashboard.Tests.Unit;

public sealed record WithOptionalAddress(Address? Ship);

public sealed class FormArgsTests
{
    private static readonly IReadOnlyList<FormField> Fields = SchemaForm.TryBuild(TestSchemas.Of<WithOptionalAddress>())!;

    private static FormCollection Form(string city, string zip) =>
        new(new Dictionary<string, StringValues> { ["args.Ship.City"] = city, ["args.Ship.Zip"] = zip });

    [Fact]
    public void Nullable_object_with_empty_fields_is_null()
    {
        var (args, errors) = FormArgs.Read(Fields, Form("", ""), bestEffort: false);

        Assert.Empty(errors);
        Assert.Equal("""{"Ship":null}""", args.ToJsonString());
    }

    [Fact]
    public void Nullable_object_with_a_value_is_an_object()
    {
        var (args, errors) = FormArgs.Read(Fields, Form("Москва", ""), bestEffort: false);

        Assert.Empty(errors);
        Assert.Equal("Москва", (string?)args["Ship"]!["City"]);
        Assert.Null(args["Ship"]!["Zip"]);
    }

    [Fact]
    public void Read_document_matches_nullable_object_semantics()
    {
        using var empty = FormArgs.ReadDocument(Fields, Form("", "")).Document;
        Assert.Equal("""{"Ship":null}""", empty.RootElement.GetRawText());

        var (doc, errors) = FormArgs.ReadDocument(Fields, Form("Москва", ""));
        using var _ = doc;
        Assert.Empty(errors);
        Assert.Equal("Москва", doc.RootElement.GetProperty("Ship").GetProperty("City").GetString());
        Assert.Equal(System.Text.Json.JsonValueKind.Null, doc.RootElement.GetProperty("Ship").GetProperty("Zip").ValueKind);
    }

    [Fact]
    public void Read_document_owns_its_buffer_after_pool_reuse()
    {
        var (doc, errors) = FormArgs.ReadDocument(Fields, Form("Москва", "101000"));
        using var _ = doc;
        Assert.Empty(errors);

        // Rent and clobber pooled arrays of matching size to catch any dangling alias to PooledBufferWriter's buffer.
        var rented = new List<byte[]>();
        try
        {
            for (var i = 0; i < 32; i++)
            {
                var buf = System.Buffers.ArrayPool<byte>.Shared.Rent(1024);
                Array.Fill(buf, (byte)'X');
                rented.Add(buf);
            }
            Assert.Equal("Москва", doc.RootElement.GetProperty("Ship").GetProperty("City").GetString());
            Assert.Equal("101000", doc.RootElement.GetProperty("Ship").GetProperty("Zip").GetString());
            Assert.True(System.Text.Json.Nodes.JsonNode.DeepEquals(
                System.Text.Json.Nodes.JsonNode.Parse("""{"Ship":{"City":"Москва","Zip":"101000"}}"""),
                System.Text.Json.Nodes.JsonNode.Parse(doc.RootElement.GetRawText())));
        }
        finally
        {
            foreach (var buf in rented)
                System.Buffers.ArrayPool<byte>.Shared.Return(buf);
        }
    }

    [Fact]
    public void Russian_language_localizes_form_errors()
    {
        var form = new FormCollection(new Dictionary<string, StringValues> { ["args.Ship.City"] = "", ["args.Ship.Zip"] = "x" });
        var requiredFields = SchemaForm.TryBuild(TestSchemas.Of<Address>())!;

        var (doc, errors) = FormArgs.ReadDocument(requiredFields, form, DashboardLanguage.Russian);
        using var _ = doc;

        Assert.Contains(errors, e => e.Path == "City" && e.Message == "обязательное поле");
    }
}
