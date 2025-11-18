using System.Net.Http.Json;
using System.Threading.Tasks.Dataflow;

// ---------------------------
// HttpClient
// ---------------------------
var httpClient = new HttpClient
{
    BaseAddress = new Uri("https://jsonplaceholder.typicode.com")
};

// IDs to fetch
var ids = Enumerable.Range(1, 50);

// ---------------------------------------------
// STEP 1: Fetch post
// ---------------------------------------------
var fetchPostBlock = new TransformBlock<int, Post>(
    async id =>
    {
        Console.WriteLine($"[FETCH] Getting post {id}");
        var post = await httpClient.GetFromJsonAsync<Post>($"/posts/{id}");
        return post!;
    },
    new ExecutionDataflowBlockOptions
    {
        MaxDegreeOfParallelism = 5,
        BoundedCapacity = 20
    }
);

// ---------------------------------------------
// STEP 2: Transform the post
// (uppercase title, trim body, add timestamp)
// ---------------------------------------------
var transformPostBlock = new TransformBlock<Post, Post>(
    post =>
    {
        Console.WriteLine($"[TRANSFORM] Processing post {post.Id}");

        post.Title = post.Title.ToUpper();
        post.Body = post.Body.Length > 50
            ? post.Body[..50] + "..."
            : post.Body;

        post.ProcessedAt = DateTime.UtcNow;

        return post;
    },
    new ExecutionDataflowBlockOptions
    {
        MaxDegreeOfParallelism = Environment.ProcessorCount
    }
);

// ---------------------------------------------
// STEP 3: Enrich post (fetch related comments)
// ---------------------------------------------
var enrichPostBlock = new TransformBlock<Post, EnrichedPost>(
    async post =>
    {
        Console.WriteLine($"[ENRICH] Getting comments for post {post.Id}");

        var comments = await httpClient
            .GetFromJsonAsync<List<Comment>>($"/posts/{post.Id}/comments");

        return new EnrichedPost
        {
            Post = post,
            Comments = comments ?? new List<Comment>()
        };
    },
    new ExecutionDataflowBlockOptions
    {
        MaxDegreeOfParallelism = 5
    }
);

// ---------------------------------------------
// STEP 4: Save to storage (simulate DB save)
// ---------------------------------------------
var saveBlock = new ActionBlock<EnrichedPost>(
    enriched =>
    {
        Console.WriteLine(
            $"[SAVE] Post {enriched.Post.Id} with {enriched.Comments.Count} comments saved to DB."
        );
    },
    new ExecutionDataflowBlockOptions
    {
        MaxDegreeOfParallelism = 3
    }
);

// ---------------------------
// LINK PIPELINE
// ---------------------------
fetchPostBlock.LinkTo(transformPostBlock, new DataflowLinkOptions { PropagateCompletion = true });
transformPostBlock.LinkTo(enrichPostBlock, new DataflowLinkOptions { PropagateCompletion = true });
enrichPostBlock.LinkTo(saveBlock, new DataflowLinkOptions { PropagateCompletion = true });

// ---------------------------
// POST DATA INTO PIPELINE
// ---------------------------
foreach (var id in ids)
{
    await fetchPostBlock.SendAsync(id);
}

fetchPostBlock.Complete();
await saveBlock.Completion;

Console.WriteLine("Pipeline complete!");


// ---------------------------

public class Post
{
    public int UserId { get; set; }
    public int Id { get; set; }
    public string Title { get; set; } = default!;
    public string Body { get; set; } = default!;
    public DateTime? ProcessedAt { get; set; }
}

public class Comment
{
    public int PostId { get; set; }
    public int Id { get; set; }
    public string Name { get; set; } = default!;
    public string Email { get; set; } = default!;
    public string Body { get; set; } = default!;
}

public class EnrichedPost
{
    public Post Post { get; set; } = default!;
    public List<Comment> Comments { get; set; } = new();
}
