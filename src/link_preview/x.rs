//! Plain text from X's public oEmbed endpoint. The page itself can be a
//! JavaScript shell with nothing but "X" in its title.
use super::{Metadata, outbound, text};
use html5ever::tokenizer::{BufferQueue, TagKind, Token, TokenSink, TokenSinkResult, Tokenizer};
use reqwest::Url;
use serde::Deserialize;
use std::cell::{Cell, RefCell};

pub(super) struct Post(u64);

fn status(url: &Url) -> Option<(&str, u64)> {
    if !matches!(
        url.host_str()?,
        "x.com"
            | "www.x.com"
            | "mobile.x.com"
            | "twitter.com"
            | "www.twitter.com"
            | "mobile.twitter.com"
    ) || !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
    {
        return None;
    }
    let path = url.path().strip_prefix('/')?;
    let (handle, id) = path.split_once("/status/")?;
    if handle != "i/web"
        && (handle.is_empty()
            || handle.len() > 15
            || !handle
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_'))
    {
        return None;
    }
    let id = id.strip_suffix('/').unwrap_or(id);
    if id.starts_with('0') || !id.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Some((handle, id.parse().ok()?))
}

impl Post {
    pub(super) fn from_url(url: &Url) -> Option<Self> {
        status(url).map(|(_, id)| Self(id))
    }

    pub(super) fn endpoint(&self) -> Url {
        // Only the numeric id identifies the post. Never forward a supplied
        // handle, query string or fragment to the provider.
        let mut url = Url::parse("https://publish.x.com/oembed?omit_script=true").unwrap();
        url.query_pairs_mut()
            .append_pair("url", &format!("https://x.com/i/status/{}", self.0));
        url
    }

    pub(super) fn parse(&self, bytes: &[u8]) -> Result<Option<Metadata>, outbound::Failure> {
        #[derive(Deserialize)]
        struct Embed {
            url: String,
            author_name: String,
            html: String,
        }
        let embed: Embed =
            serde_json::from_slice(bytes).map_err(|_| outbound::Failure::NoPreview)?;
        let url = outbound::url(&embed.url).map_err(|_| outbound::Failure::NoPreview)?;
        let Some((handle, id)) = status(&url) else {
            return Ok(None);
        };
        if id != self.0 || matches!(handle, "i" | "i/web") {
            return Ok(None);
        }
        let Some(description) = paragraph(&embed.html) else {
            return Ok(None);
        };
        let name = text(&embed.author_name, 256 - handle.len() - 4);
        let title = if name.is_empty() {
            format!("@{handle}")
        } else {
            format!("{name} (@{handle})")
        };
        Ok(Some(Metadata {
            title,
            description,
            image: None,
        }))
    }
}

// Only the paragraph inside the blockquote is the post. Keep link labels
// and line breaks, and leave out the attribution, date and widget markup.
#[derive(Clone, Copy, Default, PartialEq)]
enum Stage {
    #[default]
    Start,
    Quote,
    Body,
    Done,
    Invalid,
}

#[derive(Default)]
struct Paragraph {
    stage: Cell<Stage>,
    body: RefCell<String>,
}

impl TokenSink for Paragraph {
    type Handle = ();

    fn process_token(&self, token: Token, _: u64) -> TokenSinkResult<()> {
        use Stage::*;
        use TagKind::{EndTag, StartTag};
        let stage = self.stage.get();
        self.stage.set(match (stage, token) {
            (Done | Invalid, _) => stage,
            (Body, Token::CharacterTokens(chars)) => {
                self.body.borrow_mut().push_str(&chars);
                Body
            }
            (_, Token::CharacterTokens(chars)) if chars.trim().is_empty() => stage,
            (_, Token::TagToken(tag)) => match (stage, tag.kind, tag.name.as_ref()) {
                (Start, StartTag, "blockquote") => Quote,
                (Quote, StartTag, "p") => Body,
                (Body, StartTag, "a") => {
                    // X can append a link directly to the last word.
                    let mut body = self.body.borrow_mut();
                    if body.ends_with(char::is_alphanumeric) {
                        body.push(' ');
                    }
                    Body
                }
                (Body, EndTag, "a") => Body,
                (Body, StartTag, "br") => {
                    self.body.borrow_mut().push(' ');
                    Body
                }
                (Body, EndTag, "p") => Done,
                _ => Invalid,
            },
            _ => Invalid,
        });
        TokenSinkResult::Continue
    }
}

fn paragraph(html: &str) -> Option<String> {
    // Bound the entire snippet to the head parser's single-token limit.
    if html.len() > super::metadata::TOKEN_BYTES {
        return None;
    }
    let input = BufferQueue::default();
    input.push_back(html.into());
    let tokenizer = Tokenizer::new(Paragraph::default(), Default::default());
    let _ = tokenizer.feed(&input);
    tokenizer.end();
    let sink = tokenizer.sink;
    let body = text(&sink.body.into_inner(), 512);
    (sink.stage.get() == Stage::Done && !body.is_empty()).then_some(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::link_preview::Api;
    use serde_json::json;

    #[test]
    fn only_status_links_use_the_fixed_oembed_endpoint() {
        for link in [
            "https://x.com/Example_1/status/42",
            "https://www.x.com/i/status/42/?s=19#reply",
            "http://mobile.twitter.com/i/web/status/42",
            "https://twitter.com/other/status/42?url=https://example.org",
        ] {
            let api = Api::from_url(&Url::parse(link).unwrap()).unwrap();
            assert_eq!(
                api.endpoint().as_str(),
                "https://publish.x.com/oembed?omit_script=true&url=https%3A%2F%2Fx.com%2Fi%2Fstatus%2F42"
            );
        }
        for link in [
            "https://x.com.example.org/user/status/42",
            "https://example.org@x.com/user/status/42",
            "https://x.com:444/user/status/42",
            "ftp://twitter.com/user/status/42",
            "https://x.com/user",
            "https://x.com//status/42",
            "https://x.com/a%2fb/status/42",
            "https://x.com/user/status/42/other",
            "https://x.com/user/status/+42",
            "https://x.com/user/status/0",
            "https://x.com/user/status/18446744073709551616",
        ] {
            assert!(
                Api::from_url(&Url::parse(link).unwrap()).is_none(),
                "{link}"
            );
        }
    }

    #[test]
    fn card_uses_the_returned_author_and_only_the_post_text() {
        let post = Api::from_url(&Url::parse("https://x.com/other/status/42").unwrap()).unwrap();
        let answer = json!({
            "url": "https://twitter.com/user/status/42",
            "author_name": "A\u{202e} Name",
            "html": r#"<blockquote class="twitter-tweet"><p lang="en" dir="ltr">I can&#39;t wait<br />for<a href="https://t.co/example">雪 &amp; ☀</a>!</p>&mdash; A Name (@user) <a>yesterday</a></blockquote><script>bad()</script>"#
        });
        let card = post
            .parse(&serde_json::to_vec(&answer).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(card.title, "A Name (@user)");
        assert_eq!(card.description, "I can't wait for 雪 & ☀!");
        assert_eq!(card.image, None);
    }

    #[test]
    fn missing_mismatched_or_unreadable_embeds_give_no_card() {
        let post = Post(42);
        let mut answer = json!({
            "url": "https://x.com/user/status/43",
            "author_name": "User",
            "html": "<blockquote><p>other post</p></blockquote>"
        });
        assert!(post.parse(b"not json").is_err());
        assert!(post.parse(b"{}").is_err());
        assert_eq!(
            post.parse(&serde_json::to_vec(&answer).unwrap()).unwrap(),
            None
        );
        answer["url"] = json!("https://x.com/user/status/42");
        for html in [
            "<blockquote><p> </p>attribution</blockquote>",
            "<blockquote><p>unfinished",
            "<blockquote><p><script>bad()</script></p></blockquote>",
            "<p>wrong shape</p>",
        ] {
            answer["html"] = json!(html);
            assert_eq!(
                post.parse(&serde_json::to_vec(&answer).unwrap()).unwrap(),
                None
            );
        }
    }

    #[test]
    fn long_posts_and_names_respect_the_card_limits() {
        let mut answer = json!({
            "url": "https://x.com/user/status/42",
            "author_name": "雪".repeat(128),
            "html": format!("<blockquote><p>{}</p></blockquote>", "雪".repeat(200)),
        });
        let card = Post(42)
            .parse(&serde_json::to_vec(&answer).unwrap())
            .unwrap()
            .unwrap();
        assert!(card.title.len() <= 256 && card.title.ends_with(" (@user)"));
        assert_eq!(card.description, "雪".repeat(170));
        answer["html"] = json!(format!(
            "<blockquote><p>{}</p></blockquote>",
            "a".repeat(16 << 10)
        ));
        assert_eq!(
            Post(42)
                .parse(&serde_json::to_vec(&answer).unwrap())
                .unwrap(),
            None
        );
    }
}
